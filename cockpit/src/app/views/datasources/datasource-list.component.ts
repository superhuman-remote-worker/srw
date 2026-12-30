import {Component, computed, DestroyRef, inject, isDevMode, OnInit, signal} from '@angular/core';
import {ProjectNamePipe, injectProjectName} from '../../core/pipes/project-name.pipe';
import {NgTemplateOutlet} from '@angular/common';
import {takeUntilDestroyed} from '@angular/core/rxjs-interop';
import {forkJoin, timer} from 'rxjs';
import {TranslocoPipe, TranslocoService} from '@jsverse/transloco';
import {ApiService} from '../../core/services/api.service';
import {
    CredentialFileEntry,
    Datasource,
    DatasourceCatalogFilters,
    DatasourceConfig,
    DatasourceCreateRequest,
    DatasourceIndexStatus,
    DatasourceTestEdits,
    DatasourceTestResult,
    DatasourceType,
    DatasourceUpdateRequest,
    DatasourceScopeMode,
    EmailAccessTier,
    LinkableDatasourceProject,
    McpServerQuestionsChoice,
    RepositoryForge,
} from '../../core/models/api.model';
import {AppButtonComponent} from '../../ui/button';
import {AppIconButtonComponent} from '../../ui/icon-button';
import {AppBadgeComponent, type BadgeTone} from '../../ui/badge';
import {AppChipComponent} from '../../ui/chip';
import {AppCheckboxComponent} from '../../ui/checkbox';
import {AppInputComponent} from '../../ui/input';
import {AppSelectComponent} from '../../ui/select';
import {AppTextareaComponent} from '../../ui/textarea';
import {AppIconComponent} from '../../ui/icon';
import {AppSpinnerComponent} from '../../ui/spinner';
import {AppFormFieldComponent} from '../../ui/form-field';
import {AppDialogComponent} from '../../ui/dialog';
import {AppConfirmNameDialogComponent} from '../../ui/confirm-name-dialog';
import {CapabilitiesService} from '../../core/services/capabilities.service';
import {AppMenuComponent, AppMenuItemComponent, AppMenuTriggerDirective} from '../../ui/menu';
import {ViewportService} from '../../core/services/viewport.service';
import {UserService} from '../../core/services/user.service';
import {AdminUsersService} from '../../core/services/admin-users.service';
import {ActivatedRoute, RouterLink} from '@angular/router';
import {ConnectorDriversService} from '../../core/services/connector-drivers.service';
import {connectorTypeIcon} from '../../core/models/connector-icons';
import {
  ConnectorDriver,
  liveConnectorDrivers, managedConnectorDrivers,
  OfferedAccess,
  offeredAccess,
  publicReadWrite,
} from '../../core/models/connector-driver.model';
import {
  CLOUD_OUTBOX,
  isPlatformOwned,
  PROJECT_CLOUD,
  PROJECT_CLOUD_CHECKOUT,
  PROJECT_KB,
  PROJECT_MEMORY,
  platformConnectorOwner,
  platformConnectorOwnerId,
  platformKindLabelKey,
  platformManagedLabelKey,
  platformOwnedKind,
  USER_CLOUD_ROOT,
} from '../../core/models/platform-connector';
import {McpPicker, McpToolPickerComponent} from './mcp-tool-picker.component';
import {LiveConnectorWebhookComponent} from './live-connector-webhook.component';
import {
  ConnectorFilterBarComponent,
  ConnectorFilterToken,
  ConnectorTypeChip,
} from './connector-filter-bar.component';
import {GenericConnectorFormComponent} from './connector-forms/generic-connector-form.component';
import {CloudRootCardComponent} from './cloud-root-card.component';
import {bespokeFormFor} from './connector-forms/connector-form-registry';
import {asksForSecretAgain, pointsToAnotherHost} from './connector-forms/saved-secret';
import {
  ConnectorFormError,
  ExistingConnector,
  GenericFormValue,
  connectorFormError,
} from './connector-forms/schema-form';

type McpTransport = 'http' | 'sse';
/** One group of the "Kept by SRW" list: a project's connectors, or a
 *  person's own (My cloud, session outboxes). */
export interface KeptGroup {
  key: string;
  /** The project it belongs to, for the heading's link. */
  projectId: string | null;
  /** A project's name, as the heading. */
  label: string;
  /** The heading's translation key when there is no project name. */
  labelKey: string;
  rows: Datasource[];
}

/** The order a project's or person's connectors are listed in. */
const KEPT_KIND_ORDER: readonly string[] = [
  PROJECT_CLOUD,
  PROJECT_CLOUD_CHECKOUT,
  PROJECT_KB,
  PROJECT_MEMORY,
  USER_CLOUD_ROOT,
  CLOUD_OUTBOX,
];

function keptKindRank(ds: Datasource): number {
  const at = KEPT_KIND_ORDER.indexOf(platformOwnedKind(ds) ?? '');
  return at < 0 ? KEPT_KIND_ORDER.length : at;
}

/** The type strip's order: the types people make, then the ones SRW keeps;
 *  a type not named here (a registered driver's) goes last, by name. */
const TYPE_ORDER: readonly string[] = [
  'credentials',
  'generic',
  'repository',
  'kb',
  'postgresql',
  'neo4j',
  'mongodb',
  'webdav',
  'email',
  'mcp',
  'kubeconfig',
  'ssh_key',
  'generic_file',
  'gpt_live_sip',
  'cloud_folder',
  'cloud_folder_checkout',
  'cloud_outbox',
  'project_memory',
];

function addCounts(target: Record<string, number>, counts: Record<string, number>): void {
  for (const [type, n] of Object.entries(counts)) target[type] = (target[type] ?? 0) + n;
}

function countTypes(rows: readonly Datasource[]): Record<string, number> {
  const counts: Record<string, number> = {};
  for (const ds of rows) counts[ds.type] = (counts[ds.type] ?? 0) + 1;
  return counts;
}
type KeyValueRow = {key: string; value: string};

/** A stored MCP connector's server-questions choice; anything else follows
 *  the installation default. */
export function storedServerQuestions(
  config: DatasourceConfig | null | undefined,
): 'inherit' | McpServerQuestionsChoice {
  const value = config?.server_questions;
  return value === 'decline' || value === 'accept' ? value : 'inherit';
}

/** A connector's `tool_name`, as the API checks it (TOOL_NAME_PATTERN). */
const TOOL_NAME_PATTERN = /^[a-z][a-z0-9]*([_-][a-z0-9]+)*$/;

/**
 * Datasource management panel with full CRUD, type filtering, and connection testing.
 */
@Component({
  selector: 'app-datasource-list',
  standalone: true,
  imports: [
    ProjectNamePipe,
    TranslocoPipe,
    AppButtonComponent,
    AppIconButtonComponent,
    AppBadgeComponent,
    AppChipComponent,
    AppCheckboxComponent,
    ConnectorFilterBarComponent,
    NgTemplateOutlet,
    AppInputComponent,
    AppSelectComponent,
    AppTextareaComponent,
    AppIconComponent,
    AppSpinnerComponent,
    AppFormFieldComponent,
    McpToolPickerComponent,
    AppDialogComponent,
    AppConfirmNameDialogComponent,
    AppMenuComponent,
    AppMenuItemComponent,
    AppMenuTriggerDirective,
    GenericConnectorFormComponent,
    LiveConnectorWebhookComponent,
    RouterLink,
    CloudRootCardComponent,
  ],
  template: `
    <div class="ds-container" [class.form-open]="showForm()">
      <!-- Header -->
      <div class="header-bar">
        <h1 class="title">{{ 'datasources.title' | transloco }}</h1>
        <div class="header-actions">
          <a
            class="drivers-link"
            routerLink="/settings/connector-drivers"
            [title]="'datasources.driversLinkHint' | transloco"
          >
            <app-icon size="sm">fact_check</app-icon>
            <span class="drivers-link-text">{{ 'datasources.driversLink' | transloco }}</span>
          </a>
          <app-icon-button
            variant="ghost"
            size="sm"
            [ariaLabel]="'datasources.refresh' | transloco"
            [tooltip]="'datasources.refresh' | transloco"
            [disabled]="isLoading()"
            (clicked)="refresh()"
          >
            <app-icon size="sm">refresh</app-icon>
          </app-icon-button>
          <app-button
            variant="primary"
            [disabled]="showForm() || !capabilities.canCreateDatasources()"
            (clicked)="openCreateForm()"
          >
            {{ 'datasources.new' | transloco }}
          </app-button>
        </div>
      </div>
      @if (!capabilities.canCreateDatasources() && !showForm()) {
        <p class="create-locked" data-create-locked>
          <app-icon size="xs">lock</app-icon>
          {{ 'grants.locked.create_datasources' | transloco }}
        </p>
      }

      <!-- The user's own cloud root, a connector SRW keeps for them: its
           connection is theirs to make, here (main cloud slice 4). -->
      <app-cloud-root-card />

      <!-- The filters, shaped like the jobs list's: a type strip with
           counts, then search, Filters and a token per applied filter. The
           connectors SRW keeps for projects are hidden by default and say
           so with a token, like the jobs of archived projects. -->
      <app-connector-filter-bar
        class="catalog-toolbar"
        [chips]="typeChips()"
        [selectedType]="typeFilter()"
        [searchable]="capabilities.datasourceScopeAutoAttachAvailable()"
        [search]="catalogSearch()"
        [tokens]="filterTokens()"
        [panelOpen]="filtersOpen()"
        (typeSelect)="onTypeFilter($event)"
        (searchInput)="onCatalogSearch($event)"
        (togglePanel)="toggleFilters()"
        (removeToken)="removeFilterToken($event)"
        (clearAll)="clearFilters()"
      />

      @if (filtersOpen()) {
        <div class="catalog-filter-bar" data-catalog-filters>
          @if (capabilities.datasourceScopeAutoAttachAvailable()) {
          <div class="catalog-project-filter">
            <app-input
              size="sm"
              [value]="catalogProjectSearch()"
              (valueChange)="onCatalogProjectSearch($event)"
              [placeholder]="'datasources.catalog.projectSearch' | transloco"
              [disabled]="catalogProjectsLoading()"
            />
            <app-select
              size="sm"
              [value]="catalogProjectId()"
              (changed)="onCatalogProjectFilter($event)"
              [disabled]="catalogProjectsLoading() || catalogProjectsError()"
            >
              <option value="">{{ 'datasources.catalog.anyProject' | transloco }}</option>
              @for (project of catalogProjects(); track project.id) {
                <option [value]="project.id">{{ project.name | projectName: project.id }}</option>
              }
            </app-select>
            @if (catalogProjectsLoading()) {
              <app-spinner size="sm" />
            } @else if (catalogProjectsNextCursor()) {
              <app-button size="sm" variant="ghost" (clicked)="loadMoreCatalogProjects()">
                {{ 'datasources.catalog.moreProjects' | transloco }}
              </app-button>
            }
          </div>
          <app-select size="sm" [value]="scopeFilter()" (changed)="onScopeFilter($event)">
            <option value="all">{{ 'datasources.catalog.anyAvailability' | transloco }}</option>
            <option value="scope-all">{{ 'datasources.catalog.everywhere' | transloco }}</option>
            <option value="projects">{{ 'datasources.catalog.projectScoped' | transloco }}</option>
            <option value="unavailable">{{ 'datasources.catalog.unavailable' | transloco }}</option>
          </app-select>
          <app-select size="sm" [value]="automaticFilter()" (changed)="onAutomaticFilter($event)">
            <option value="all">{{ 'datasources.catalog.anyDefault' | transloco }}</option>
            <option value="automatic">{{ 'datasources.catalog.automatic' | transloco }}</option>
            <option value="manual">{{ 'datasources.catalog.manual' | transloco }}</option>
          </app-select>
          <app-select size="sm" [value]="ownershipFilter()" (changed)="onOwnershipFilter($event)">
            <option value="all">{{ 'datasources.catalog.mineAndShared' | transloco }}</option>
            <option value="mine">{{ 'datasources.catalog.mine' | transloco }}</option>
            <option value="shared">{{ 'datasources.catalog.shared' | transloco }}</option>
          </app-select>
          <app-select size="sm" [value]="visibilityFilter()" (changed)="onVisibilityFilter($event)">
            <option value="all">{{ 'datasources.catalog.anyVisibility' | transloco }}</option>
            <option value="private">{{ 'datasources.catalog.private' | transloco }}</option>
            <option value="public">{{ 'datasources.catalog.public' | transloco }}</option>
          </app-select>
          }
          <div class="kept-toggle">
            <app-checkbox size="sm" data-show-kept [checked]="showKept()" (changed)="setShowKept($event)">
              {{ 'datasources.kept.show' | transloco }}
            </app-checkbox>
            <p class="kept-toggle__hint">{{ 'datasources.kept.showHint' | transloco }}</p>
          </div>
        </div>
      }

      <!-- Messages -->
      @if (successMessage()) {
        <div class="msg success-msg">
          <span>{{ successMessage() }}</span>
          <app-button variant="ghost" size="sm" (clicked)="successMessage.set(null)">
            {{ 'datasources.dismiss' | transloco }}
          </app-button>
        </div>
      }
      @if (errorMessage()) {
        <div class="msg error-msg">
          <span>{{ errorMessage() }}</span>
          <app-button variant="ghost" size="sm" (clicked)="errorMessage.set(null)">
            {{ 'datasources.dismiss' | transloco }}
          </app-button>
        </div>
      }

      <!-- Create/Edit Form -->
      @if (showForm()) {
        <div class="form-panel">
          <div class="form-header">
            <span>{{ (editingId() ? 'datasources.form.editTitle' : 'datasources.form.newTitle') | transloco }}</span>
            <app-icon-button
              variant="ghost"
              size="sm"
              [ariaLabel]="'datasources.form.close' | transloco"
              (clicked)="closeForm()"
            >
              <app-icon size="sm">close</app-icon>
            </app-icon-button>
          </div>

          <div class="form-body">
            <div class="form-row">
              <app-form-field class="flex-1" [label]="'datasources.form.nameLabel' | transloco" [required]="true">
                <app-input
                  size="sm"
                  [value]="formData.name"
                  (valueChange)="formData.name = $event"
                  [placeholder]="'datasources.form.namePlaceholder' | transloco"
                  [disabled]="isSaving()"
                />
              </app-form-field>
              <app-form-field [label]="'datasources.form.typeLabel' | transloco" [required]="true">
                <app-select
                  size="sm"
                  [value]="formData.type"
                  (changed)="onTypeSelect($event)"
                  [disabled]="isSaving() || !!editingId()"
                >
                  <optgroup [label]="'datasources.form.typeGroupCli' | transloco">
                    <option value="credentials">{{ 'datasources.form.optCredentials' | transloco }}</option>
                    <option value="generic">{{ 'datasources.form.optGeneric' | transloco }}</option>
                  </optgroup>
                  <optgroup [label]="'datasources.form.typeGroupKnowledge' | transloco">
                    <option value="repository">{{ 'datasources.form.optRepository' | transloco }}</option>
                    <option value="kb">{{ 'datasources.form.optKb' | transloco }}</option>
                  </optgroup>
                  <optgroup [label]="'datasources.form.typeGroupManaged' | transloco">
                    <option value="postgresql">{{ 'datasources.form.optPostgresql' | transloco }}</option>
                    <option value="neo4j">{{ 'datasources.form.optNeo4j' | transloco }}</option>
                    <option value="mongodb">{{ 'datasources.form.optMongodb' | transloco }}</option>
                    <option value="webdav">{{ 'datasources.form.optWebdav' | transloco }}</option>
                    <option value="email">{{ 'datasources.form.optEmail' | transloco }}</option>
                  </optgroup>
                  <optgroup [label]="'datasources.form.typeGroupCredentialFiles' | transloco">
                    <option value="kubeconfig">{{ 'datasources.form.optKubeconfig' | transloco }}</option>
                    <option value="ssh_key">{{ 'datasources.form.optSshKey' | transloco }}</option>
                    <option value="generic_file">{{ 'datasources.form.optGenericFile' | transloco }}</option>
                  </optgroup>
                  <optgroup [label]="'datasources.form.typeGroupMcp' | transloco">
                    <option value="mcp">{{ 'datasources.form.optMcp' | transloco }}</option>
                    <!-- The managed MCP servers this deployment installs (the
                         matrix's managed tier): each takes the generic form. -->
                    @for (driver of managedDrivers(); track driver.name) {
                      <option [value]="driver.legacy_type">{{ 'datasources.filter.' + driver.legacy_type | transloco }}</option>
                    }
                  </optgroup>
                  @if (liveDrivers().length) {
                    <optgroup [label]="'datasources.form.typeGroupLive' | transloco">
                      @for (driver of liveDrivers(); track driver.name) {
                        <option [value]="driver.legacy_type">{{ 'datasources.filter.' + driver.legacy_type | transloco }}</option>
                      }
                    </optgroup>
                  }
                </app-select>
              </app-form-field>
            </div>

            <!-- The name the agent sees (tool_name): not unique, so one
                 account's graph-c01 and graph-c02 can each be "graph" to the
                 job of their own project. SRW names the connectors it keeps. -->
            @if (!editingKept()) {
              <app-form-field
                [label]="'datasources.form.toolNameLabel' | transloco"
                [optional]="'datasources.form.optional' | transloco"
                [hint]="'datasources.form.toolNameHint' | transloco"
                [error]="toolNameInvalid() ? ('datasources.form.toolNameInvalid' | transloco) : ''"
              >
                <app-input
                  size="sm"
                  data-tool-name
                  [value]="formData.tool_name"
                  (valueChange)="formData.tool_name = $event"
                  [placeholder]="'datasources.form.toolNamePlaceholder' | transloco"
                  [disabled]="isSaving()"
                />
              </app-form-field>
            }

            <!-- Development only: render this built-in through the generic
                 form instead of its bespoke section (connector-form-registry). -->
            @if (devMode && formDriver() && hasBespokeForm()) {
              <label class="generic-preview-toggle">
                <input
                  type="checkbox"
                  [checked]="genericFormPreview()"
                  (change)="setGenericFormPreview($any($event.target).checked)"
                  [disabled]="isSaving()"
                >
                <span>
                  {{ 'datasources.generic.previewToggle' | transloco }}
                  <small>{{ 'datasources.generic.previewHint' | transloco }}</small>
                </span>
              </label>
            }

            <!-- Bespoke sections (by driver name, connector-form-registry.ts)
                 until the description; the generic form replaces them all. -->
            @if (!useGenericForm()) {
            @if (formData.type === 'mcp') {
              <app-form-field
                [label]="'datasources.form.mcpTransportLabel' | transloco"
                [required]="true"
              >
                <app-select
                  size="sm"
                  [value]="formData.mcpTransport"
                  (changed)="onMcpTransportSelect($event)"
                  [disabled]="isSaving()"
                >
                  <option value="http">{{ 'datasources.form.mcpTransportHttp' | transloco }}</option>
                  <option value="sse">{{ 'datasources.form.mcpTransportSse' | transloco }}</option>
                </app-select>
              </app-form-field>
            }

            <!-- Connection URL (required for non-generic, non-credential-file types) -->
            @if (hasConnectionUrl() && !isEnvType()) {
              <app-form-field
                [label]="(isGitBackedType() ? 'datasources.form.repoUrlLabel' : 'datasources.form.connectionUrlLabel') | transloco"
                [required]="true"
              >
                <app-input
                  size="sm"
                  class="mono"
                  [value]="formData.connection_url"
                  (valueChange)="onConnectionUrlChange($event)"
                  [placeholder]="urlPlaceholder()"
                  [disabled]="isSaving()"
                />
              </app-form-field>
              @if (showsSqlLoginNotice()) {
                <div class="trust-notice" data-testid="sql-login-notice">
                  <app-icon size="sm">shield</app-icon>
                  <div>
                    <strong>{{ 'datasources.form.sqlLoginNoticeTitle' | transloco }}.</strong>
                    {{ 'datasources.form.sqlLoginNotice' | transloco }}
                  </div>
                </div>
              }
            }

            <!-- Generic: optional connection URL -->
            @if (isEnvType()) {
              <app-form-field [label]="'datasources.form.connectionUrlLabel' | transloco" [optional]="'datasources.form.optional' | transloco">
                <app-input
                  size="sm"
                  class="mono"
                  [value]="formData.connection_url"
                  (valueChange)="onConnectionUrlChange($event)"
                  [placeholder]="'datasources.form.genericUrlPlaceholder' | transloco"
                  [disabled]="isSaving()"
                />
              </app-form-field>
            }
            @if (needsSecretAgain()) {
              <div class="trust-notice" data-testid="secret-again-notice">
                <app-icon size="sm">key</app-icon>
                <div>{{ 'datasources.form.secretAgainNotice' | transloco }}</div>
              </div>
            }
            }

            <app-form-field
              [label]="'datasources.form.descriptionLabel' | transloco"
              [required]="formData.type === 'generic'"
            >
              <app-textarea
                size="sm"
                [value]="formData.description"
                (valueChange)="formData.description = $event"
                [placeholder]="(formData.type === 'generic' ? 'datasources.form.descriptionPlaceholderGeneric' : 'datasources.form.descriptionPlaceholderManaged') | transloco"
                [rows]="formData.type === 'generic' ? 3 : 2"
                [disabled]="isSaving()"
              />
            </app-form-field>

            @if (formData.type === 'gpt_live_sip' && editingId()) {
              <app-live-connector-webhook [connectorId]="editingId()!" />
            }
            @if (useGenericForm()) {
              <app-generic-connector-form
                [driver]="formDriver()!"
                [editing]="!!editingId()"
                [disabled]="isSaving()"
                [existing]="genericFormExisting"
                [error]="genericFormError()"
                (valueChange)="genericFormValue.set($event); invalidateCatalog()"
              />
            } @else {
            @if (formData.type === 'mcp') {
              <app-form-field
                [label]="'datasources.form.mcpTokenLabel' | transloco"
                [optional]="'datasources.form.optional' | transloco"
              >
                <app-input
                  size="sm"
                  type="password"
                  class="mono"
                  [value]="formData.mcpToken"
                  (valueChange)="formData.mcpToken = $event; invalidateCatalog()"
                  [placeholder]="'datasources.form.mcpTokenPlaceholder' | transloco"
                  [disabled]="isSaving()"
                />
              </app-form-field>
              <app-form-field
                [label]="'datasources.form.mcpHeadersLabel' | transloco"
                [optional]="'datasources.form.optional' | transloco"
              >
                <div class="env-vars-editor">
                  @for (header of formData.mcpHeaders; track $index) {
                    <div class="env-var-row">
                      <app-input
                        size="sm"
                        class="mono env-key"
                        [value]="header.key"
                        (valueChange)="header.key = $event; invalidateCatalog()"
                        [placeholder]="'datasources.form.mcpHeaderKeyPlaceholder' | transloco"
                        [disabled]="isSaving()"
                      />
                      <span class="env-eq">:</span>
                      <app-input
                        size="sm"
                        type="password"
                        class="mono env-val"
                        [value]="header.value"
                        (valueChange)="header.value = $event; invalidateCatalog()"
                        [placeholder]="'datasources.form.mcpHeaderValuePlaceholder' | transloco"
                        [disabled]="isSaving()"
                      />
                      <app-icon-button
                        variant="danger"
                        size="sm"
                        [ariaLabel]="'datasources.form.envRemoveTooltip' | transloco"
                        [tooltip]="'datasources.form.envRemoveTooltip' | transloco"
                        [disabled]="isSaving()"
                        (clicked)="removeMcpHeader($index)"
                      >
                        <app-icon size="sm">close</app-icon>
                      </app-icon-button>
                    </div>
                  }
                  <app-button
                    variant="ghost"
                    size="sm"
                    class="btn-add-env"
                    [disabled]="isSaving()"
                    (clicked)="addMcpHeader()"
                  >
                    <app-icon size="sm">add</app-icon>
                    {{ 'datasources.form.mcpHeaderAdd' | transloco }}
                  </app-button>
                </div>
              </app-form-field>
              @if (editingId() && !needsSecretAgain()) {
                <div class="credential-retain-hint">
                  {{ 'datasources.form.mcpCredentialsRetainHint' | transloco }}
                </div>
              }
            }

            <!-- Generic: CLI hint -->
            @if (isEnvType()) {
              <app-form-field [label]="'datasources.form.cliHintLabel' | transloco" [optional]="'datasources.form.optional' | transloco">
                <app-input
                  size="sm"
                  class="mono"
                  [value]="formData.cli_hint"
                  (valueChange)="formData.cli_hint = $event"
                  [placeholder]="'datasources.form.cliHintPlaceholder' | transloco"
                  [disabled]="isSaving()"
                />
              </app-form-field>
            }

            <!-- Generic: Environment Variables -->
            @if (isEnvType()) {
              <app-form-field [label]="'datasources.form.envVarsLabel' | transloco" [hint]="(formData.type === 'credentials' ? 'datasources.form.credentialsEnvHint' : 'datasources.form.envHint') | transloco">
                <div class="env-vars-editor">
                  @for (envVar of envVars; track $index) {
                    <div class="env-var-row">
                      <app-input
                        size="sm"
                        class="mono env-key"
                        [value]="envVar.key"
                        (valueChange)="envVar.key = $event"
                        [placeholder]="'datasources.form.envKeyPlaceholder' | transloco"
                        [disabled]="isSaving()"
                      />
                      <span class="env-eq">=</span>
                      <app-input
                        size="sm"
                        type="password"
                        class="mono env-val"
                        [value]="envVar.value"
                        (valueChange)="envVar.value = $event"
                        [placeholder]="'datasources.form.envValuePlaceholder' | transloco"
                        [disabled]="isSaving()"
                      />
                      <app-icon-button
                        variant="danger"
                        size="sm"
                        [ariaLabel]="'datasources.form.envRemoveTooltip' | transloco"
                        [tooltip]="'datasources.form.envRemoveTooltip' | transloco"
                        [disabled]="isSaving()"
                        (clicked)="removeEnvVar($index)"
                      >
                        <app-icon size="sm">close</app-icon>
                      </app-icon-button>
                    </div>
                  }
                  <app-button
                    variant="ghost"
                    size="sm"
                    class="btn-add-env"
                    [disabled]="isSaving()"
                    (clicked)="addEnvVar()"
                  >
                    <app-icon size="sm">add</app-icon> {{ 'datasources.form.envAdd' | transloco }}
                  </app-button>
                </div>
              </app-form-field>
            }

            <!-- Git-backed datasource: default branch -->
            @if (isGitBackedType()) {
              <app-form-field [label]="'datasources.form.defaultBranchLabel' | transloco" [optional]="'datasources.form.optional' | transloco">
                <app-input
                  size="sm"
                  [value]="formData.default_branch"
                  (valueChange)="formData.default_branch = $event"
                  [placeholder]="'datasources.form.defaultBranchPlaceholder' | transloco"
                  [disabled]="isSaving()"
                />
              </app-form-field>
            }

            <!-- OKF Knowledge Base: repository-relative note root -->
            @if (formData.type === 'kb') {
              <app-form-field
                [label]="'datasources.form.okfRootLabel' | transloco"
                [hint]="'datasources.form.okfRootHint' | transloco"
                [optional]="'datasources.form.optional' | transloco"
              >
                <app-input
                  size="sm"
                  class="mono"
                  [value]="formData.root_path"
                  (valueChange)="formData.root_path = $event"
                  [placeholder]="'datasources.form.okfRootPlaceholder' | transloco"
                  [disabled]="isSaving()"
                />
              </app-form-field>
            }

            <!-- Repository: forge. github.com/gitlab.com default automatically;
                 any other host is left blank (required) since a self-hosted
                 Gitea and GitLab can't be told apart by URL alone. -->
            @if (formData.type === 'repository') {
              <app-form-field [label]="'datasources.form.forgeLabel' | transloco" [required]="true">
                <app-select
                  size="sm"
                  [value]="formData.forge"
                  (changed)="onForgeSelect($event)"
                  [disabled]="isSaving()"
                >
                  <option value="">{{ 'datasources.form.forgePlaceholder' | transloco }}</option>
                  <option value="github">{{ 'datasources.form.forgeGithub' | transloco }}</option>
                  <option value="gitea">{{ 'datasources.form.forgeGitea' | transloco }}</option>
                  <option value="gitlab">{{ 'datasources.form.forgeGitlab' | transloco }}</option>
                </app-select>
              </app-form-field>
            }

            <!-- Git-backed datasource: auth method -->
            @if (isGitBackedType()) {
              <app-form-field [label]="'datasources.form.authMethodLabel' | transloco" [required]="true">
                <app-select
                  size="sm"
                  [value]="gitAuthMethod"
                  (changed)="onGitAuthMethodChange($event)"
                  [disabled]="isSaving()"
                >
                  <option value="token">{{ 'datasources.form.authToken' | transloco }}</option>
                  <option value="ssh">{{ 'datasources.form.authSsh' | transloco }}</option>
                </app-select>
              </app-form-field>
              @if (gitAuthMethod === 'token') {
                <app-form-field [label]="'datasources.form.tokenLabel' | transloco">
                  <app-input
                    size="sm"
                    type="password"
                    class="mono"
                    [value]="formCredentials.password"
                    (valueChange)="formCredentials.password = $event"
                    [placeholder]="'datasources.form.tokenPlaceholder' | transloco"
                    [disabled]="isSaving()"
                  />
                </app-form-field>
                @if (formData.type === 'repository' && formData.forge === 'github') {
                  <div class="form-hint">{{ 'datasources.form.forgeTokenHintGithub' | transloco }}</div>
                }
                @if (formData.type === 'repository' && formData.forge === 'gitlab') {
                  <div class="form-hint">{{ 'datasources.form.forgeTokenHintGitlab' | transloco }}</div>
                }
                @if (formData.type === 'repository' && formData.forge === 'gitea') {
                  <div class="trust-notice">
                    <app-icon size="sm">warning</app-icon>
                    <div>{{ 'datasources.form.forgeTokenHintGitea' | transloco }}</div>
                  </div>
                }
                @if (formData.type === 'repository') {
                  <app-form-field [label]="'datasources.form.upstreamCaLabel' | transloco">
                    <app-textarea
                      size="sm"
                      class="mono"
                      [value]="repoUpstreamCa"
                      (valueChange)="repoUpstreamCa = $event"
                      placeholder="-----BEGIN CERTIFICATE-----"
                      [rows]="2"
                      [disabled]="isSaving()"
                    />
                  </app-form-field>
                  <div class="form-hint">{{ 'datasources.form.upstreamCaHint' | transloco }}</div>
                }
              }
              @if (gitAuthMethod === 'ssh') {
                <app-form-field [label]="'datasources.form.sshKeyLabel' | transloco">
                  <app-textarea
                    size="sm"
                    class="mono"
                    [value]="gitSshKey"
                    (valueChange)="gitSshKey = $event"
                    placeholder="-----BEGIN OPENSSH PRIVATE KEY-----&#10;...&#10;-----END OPENSSH PRIVATE KEY-----"
                    [rows]="5"
                    [disabled]="isSaving() || isGeneratingKey()"
                  />
                </app-form-field>
                <div class="ssh-key-actions">
                  @if (!showGenerateConfirm()) {
                    <app-button
                      size="sm"
                      variant="secondary"
                      type="button"
                      [disabled]="isSaving() || isGeneratingKey()"
                      (clicked)="onGenerateSshKeyClick()"
                    >
                      @if (isGeneratingKey()) {
                        <app-spinner size="sm" />
                        {{ 'datasources.form.sshGenerateBusy' | transloco }}
                      } @else {
                        {{ 'datasources.form.sshGenerate' | transloco }}
                      }
                    </app-button>
                  } @else {
                    <span class="confirm-text">
                      {{ 'datasources.form.sshGenerateConfirm' | transloco }}
                    </span>
                    <app-button
                      size="sm"
                      variant="primary"
                      type="button"
                      (clicked)="confirmGenerateSshKey()"
                    >
                      {{ 'datasources.form.sshGenerateReplace' | transloco }}
                    </app-button>
                    <app-button
                      size="sm"
                      variant="secondary"
                      type="button"
                      (clicked)="cancelGenerateSshKey()"
                    >
                      {{ 'datasources.form.cancel' | transloco }}
                    </app-button>
                  }
                </div>
                @if (formData.type === 'repository') {
                  <app-form-field [label]="'datasources.form.sshKnownHostsLabel' | transloco">
                    <app-textarea
                      size="sm"
                      class="mono"
                      [value]="sshKnownHosts"
                      (valueChange)="sshKnownHosts = $event"
                      placeholder="ssh-ed25519 AAAA..."
                      [rows]="2"
                      [disabled]="isSaving()"
                    />
                  </app-form-field>
                  <div class="form-hint">{{ 'datasources.form.sshKnownHostsHint' | transloco }}</div>
                }
              }
              @if (editingId()) {
                <div class="credential-retain-hint">
                  {{ 'datasources.form.credentialsRetainHint' | transloco }}
                </div>
              }
              @if (patScopeHintKey(); as scopeHint) {
                <div class="form-hint">{{ scopeHint | transloco }}</div>
              }
              <div class="form-hint">
                {{ (formData.type === 'kb' ? 'datasources.form.kbHint' : 'datasources.form.repoHint') | transloco }}
              </div>
            }

            <!-- Managed connectors: credentials -->
            @if (formData.type === 'neo4j' || formData.type === 'webdav') {
              <div class="form-row">
                <app-form-field class="flex-1" [label]="'datasources.form.usernameLabel' | transloco">
                  <app-input
                    size="sm"
                    [value]="formCredentials.username"
                    (valueChange)="formCredentials.username = $event"
                    [placeholder]="'datasources.form.usernamePlaceholder' | transloco"
                    [disabled]="isSaving()"
                  />
                </app-form-field>
                <app-form-field class="flex-1" [label]="'datasources.form.passwordLabel' | transloco">
                  <app-input
                    size="sm"
                    type="password"
                    [value]="formCredentials.password"
                    (valueChange)="formCredentials.password = $event"
                    [placeholder]="'datasources.form.passwordPlaceholder' | transloco"
                    [disabled]="isSaving()"
                  />
                </app-form-field>
              </div>
            }

            <!-- Email (IMAP/SMTP): provider preset, credentials, tier + scoping -->
            @if (formData.type === 'email') {
              <app-form-field [label]="'datasources.form.emailProviderLabel' | transloco">
                <app-select
                  size="sm"
                  [value]="emailForm.provider"
                  (changed)="onEmailProviderSelect($event)"
                  [disabled]="isSaving()"
                >
                  <option value="custom">{{ 'datasources.form.emailProviderCustom' | transloco }}</option>
                  <option value="microsoft_graph">Microsoft 365 (Graph)</option>
                  <option value="gmail">{{ 'datasources.form.emailProviderGmail' | transloco }}</option>
                  <option value="fastmail">{{ 'datasources.form.emailProviderFastmail' | transloco }}</option>
                  <option value="icloud">{{ 'datasources.form.emailProviderIcloud' | transloco }}</option>
                  <option value="yahoo">{{ 'datasources.form.emailProviderYahoo' | transloco }}</option>
                  <option value="mailbox">{{ 'datasources.form.emailProviderMailbox' | transloco }}</option>
                  <option value="gmx">{{ 'datasources.form.emailProviderGmx' | transloco }}</option>
                </app-select>
              </app-form-field>
              @if (emailForm.provider === 'fastmail') {
                <div class="form-hint">{{ 'datasources.form.emailProviderFastmailHint' | transloco }}</div>
              }
              @if (emailForm.provider === 'icloud') {
                <div class="form-hint">{{ 'datasources.form.emailProviderIcloudHint' | transloco }}</div>
              }
              @if (emailForm.provider === 'microsoft_graph') {
                <div class="form-hint">{{ 'datasources.form.emailGraphHint' | transloco }}</div>
                @if (emailForm.certificate) {
                  <app-button size="sm" (clicked)="downloadMailCertificate()">{{ 'datasources.form.emailDownload' | transloco }}</app-button>
                }
                @if (emailForm.expires_on && mailExpiresSoon()) {
                  <div class="form-hint" role="alert">{{ 'datasources.form.emailExpiryWarning' | transloco }} {{ emailForm.expires_on }}</div>
                }
                <app-form-field [label]="'datasources.form.emailCredential' | transloco">
                  <app-select size="sm" [value]="emailForm.auth" (changed)="emailForm.auth = $event ?? emailForm.auth" [disabled]="isSaving()">
                    @if (emailForm.savedGraph) {<option value="keep">{{ 'datasources.form.emailKeep' | transloco }}</option>}
                    <option value="generate">{{ 'datasources.form.emailGenerate' | transloco }}</option>
                    <option value="secret">{{ 'datasources.form.emailSecret' | transloco }}</option>
                  </app-select>
                </app-form-field>
                <div class="form-row">
                  <app-form-field class="flex-1" [label]="'datasources.form.emailTenant' | transloco">
                    <app-input size="sm" [value]="emailForm.tenant_id" (valueChange)="emailForm.tenant_id = $event" [disabled]="isSaving() || emailForm.auth === 'keep'" />
                  </app-form-field>
                  <app-form-field class="flex-1" [label]="'datasources.form.emailClient' | transloco">
                    <app-input size="sm" [value]="emailForm.client_id" (valueChange)="emailForm.client_id = $event" [disabled]="isSaving() || emailForm.auth === 'keep'" />
                  </app-form-field>
                </div>
                <app-form-field [label]="'datasources.form.emailMailbox' | transloco">
                  <app-input size="sm" [value]="emailForm.mailbox" (valueChange)="emailForm.mailbox = $event" [disabled]="isSaving() || emailForm.auth === 'keep'" />
                </app-form-field>
                @if (emailForm.auth === 'secret') {
                  <app-form-field [label]="'datasources.form.emailSecret' | transloco">
                    <app-input size="sm" type="password" [value]="emailForm.secret" (valueChange)="emailForm.secret = $event" [disabled]="isSaving()" />
                  </app-form-field>
                  <app-form-field [label]="'datasources.form.emailExpiry' | transloco">
                    <app-input size="sm" placeholder="YYYY-MM-DD" [value]="emailForm.expires_on" (valueChange)="emailForm.expires_on = $event" [disabled]="isSaving()" />
                  </app-form-field>
                }
              } @else {
              <div class="form-hint">{{ 'datasources.form.emailOauthNotice' | transloco }}</div>

              <div class="form-row">
                <app-form-field class="flex-1" [label]="'datasources.form.usernameLabel' | transloco">
                  <app-input
                    size="sm"
                    [value]="formCredentials.username"
                    (valueChange)="formCredentials.username = $event"
                    [placeholder]="'datasources.form.emailUsernamePlaceholder' | transloco"
                    [disabled]="isSaving()"
                  />
                </app-form-field>
                <app-form-field
                  class="flex-1"
                  [label]="'datasources.form.emailPasswordLabel' | transloco"
                  [hint]="'datasources.form.emailAppPasswordHint' | transloco"
                >
                  <app-input
                    size="sm"
                    type="password"
                    [value]="formCredentials.password"
                    (valueChange)="formCredentials.password = $event"
                    [placeholder]="'datasources.form.passwordPlaceholder' | transloco"
                    [disabled]="isSaving()"
                  />
                </app-form-field>
              </div>
              @if (editingId()) {
                <div class="credential-retain-hint">
                  {{ 'datasources.form.credentialsRetainHint' | transloco }}
                </div>
              }

              <div class="form-row">
                <app-form-field class="flex-1" [label]="'datasources.form.emailImapHostLabel' | transloco" [required]="true">
                  <app-input
                    size="sm"
                    class="mono"
                    [value]="emailForm.imap_host"
                    (valueChange)="emailForm.imap_host = $event"
                    placeholder="imap.example.com"
                    [disabled]="isSaving()"
                  />
                </app-form-field>
                <app-form-field [label]="'datasources.form.emailImapPortLabel' | transloco">
                  <app-input
                    size="sm"
                    class="mono"
                    [value]="emailForm.imap_port"
                    (valueChange)="emailForm.imap_port = $event"
                    placeholder="993"
                    [disabled]="isSaving()"
                  />
                </app-form-field>
                <app-form-field [label]="'datasources.form.emailSecurityLabel' | transloco">
                  <app-select
                    size="sm"
                    [value]="emailForm.imap_security"
                    (changed)="onEmailSecurityChange('imap', $event)"
                    [disabled]="isSaving()"
                  >
                    <option value="ssl">{{ 'datasources.form.emailSecuritySsl' | transloco }}</option>
                    <option value="starttls">{{ 'datasources.form.emailSecurityStarttls' | transloco }}</option>
                  </app-select>
                </app-form-field>
              </div>

              }
              <app-form-field
                [label]="'datasources.form.emailAccessLabel' | transloco"
                [hint]="emailAccessHintKey() | transloco"
              >
                <app-select
                  size="sm"
                  [value]="emailForm.access"
                  (changed)="onEmailAccessChange($event)"
                  [disabled]="isSaving()"
                >
                  <option value="read">{{ 'datasources.form.emailAccessRead' | transloco }}</option>
                  <option value="read_write">{{ 'datasources.form.emailAccessReadWrite' | transloco }}</option>
                  <option value="draft">{{ 'datasources.form.emailAccessDraft' | transloco }}</option>
                  <option value="send">{{ 'datasources.form.emailAccessSend' | transloco }}</option>
                </app-select>
              </app-form-field>

              @if (emailForm.access === 'send' && emailForm.provider !== 'microsoft_graph') {
                <div class="form-row">
                  <app-form-field class="flex-1" [label]="'datasources.form.emailSmtpHostLabel' | transloco" [required]="true">
                    <app-input
                      size="sm"
                      class="mono"
                      [value]="emailForm.smtp_host"
                      (valueChange)="emailForm.smtp_host = $event"
                      placeholder="smtp.example.com"
                      [disabled]="isSaving()"
                    />
                  </app-form-field>
                  <app-form-field [label]="'datasources.form.emailSmtpPortLabel' | transloco">
                    <app-input
                      size="sm"
                      class="mono"
                      [value]="emailForm.smtp_port"
                      (valueChange)="emailForm.smtp_port = $event"
                      placeholder="587"
                      [disabled]="isSaving()"
                    />
                  </app-form-field>
                  <app-form-field [label]="'datasources.form.emailSecurityLabel' | transloco">
                    <app-select
                      size="sm"
                      [value]="emailForm.smtp_security"
                      (changed)="onEmailSecurityChange('smtp', $event)"
                      [disabled]="isSaving()"
                    >
                      <option value="ssl">{{ 'datasources.form.emailSecuritySsl' | transloco }}</option>
                      <option value="starttls">{{ 'datasources.form.emailSecurityStarttls' | transloco }}</option>
                    </app-select>
                  </app-form-field>
                </div>
              }

              <app-form-field
                [label]="'datasources.form.emailFoldersLabel' | transloco"
                [hint]="'datasources.form.emailFoldersHint' | transloco"
                [optional]="'datasources.form.optional' | transloco"
              >
                <app-input
                  size="sm"
                  class="mono"
                  [value]="emailForm.folders"
                  (valueChange)="emailForm.folders = $event"
                  [placeholder]="'datasources.form.emailFoldersPlaceholder' | transloco"
                  [disabled]="isSaving()"
                />
              </app-form-field>
              @if (emailForm.access === 'send' && !emailForm.folders.trim()) {
                <div class="trust-notice">
                  <app-icon size="sm">warning</app-icon>
                  <div>{{ 'datasources.form.emailSendFoldersWarning' | transloco }}</div>
                </div>
              }

              <div class="form-row">
                <app-form-field
                  class="flex-1"
                  [label]="'datasources.form.emailDraftsFolderLabel' | transloco"
                  [optional]="'datasources.form.optional' | transloco"
                >
                  <app-input
                    size="sm"
                    class="mono"
                    [value]="emailForm.drafts_folder"
                    (valueChange)="emailForm.drafts_folder = $event"
                    placeholder="Drafts"
                    [disabled]="isSaving()"
                  />
                </app-form-field>
                <app-form-field
                  class="flex-1"
                  [label]="'datasources.form.emailFromAddressLabel' | transloco"
                  [optional]="'datasources.form.optional' | transloco"
                >
                  <app-input
                    size="sm"
                    class="mono"
                    [value]="emailForm.from_address"
                    (valueChange)="emailForm.from_address = $event"
                    placeholder="user@example.com"
                    [disabled]="isSaving()"
                  />
                </app-form-field>
              </div>

              @if (emailForm.access === 'send' || emailForm.access === 'draft') {
                <app-form-field [label]="'datasources.form.emailSignature' | transloco" [hint]="'datasources.form.emailSignatureHint' | transloco">
                  <app-textarea size="sm" [value]="emailForm.signature"
                    (valueChange)="emailForm.signature = $event" [rows]="4" [disabled]="isSaving()" />
                </app-form-field>
              }

              <app-form-field
                [label]="'datasources.form.emailRecipientsLabel' | transloco"
                [hint]="'datasources.form.emailRecipientsHint' | transloco"
                [optional]="'datasources.form.optional' | transloco"
              >
                <app-input
                  size="sm"
                  class="mono"
                  [value]="emailForm.recipient_allowlist"
                  (valueChange)="emailForm.recipient_allowlist = $event; emailForm.allow_all_recipients = false"
                  [placeholder]="'datasources.form.emailRecipientsPlaceholder' | transloco"
                  [disabled]="isSaving()"
                />
              </app-form-field>

              @for (kind of ['imap','smtp']; track kind) {
                @if (emailForm.tls_pins[kind]; as pin) {
                  <div class="form-hint">{{ kind.toUpperCase() }} · {{ pin.host }} · {{ pin.port }}
                    <app-button size="sm" type="button" variant="secondary" (clicked)="removeMailTrust(kind)">{{ 'datasources.form.emailRemoveTrust' | transloco }}</app-button>
                  </div>
                }
              }
              @if (emailHasWildcard()) {
                <label class="form-warning">
                  <input type="checkbox" [checked]="emailForm.allow_all_recipients"
                    (change)="emailForm.allow_all_recipients = $any($event.target).checked" [disabled]="isSaving()" />
                  {{ 'datasources.form.emailAllowAll' | transloco }}
                </label>
              }
              @if (emailForm.access === 'send') {
                <app-form-field [label]="'datasources.form.emailLimit' | transloco">
                  <app-input size="sm" type="number" [value]="emailForm.send_limit"
                    (valueChange)="emailForm.send_limit = $event" [disabled]="isSaving()" />
                </app-form-field>
                <app-form-field
                  [label]="'datasources.form.emailUnattendedSendLabel' | transloco"
                  [hint]="'datasources.form.emailUnattendedSendHint' | transloco"
                >
                  <label class="toggle-label">
                    <input
                      type="checkbox"
                      [checked]="emailForm.unattended_send"
                      (change)="emailForm.unattended_send = $any($event.target).checked"
                      [disabled]="isSaving()"
                    >
                    {{ 'datasources.form.emailUnattendedSendToggle' | transloco }}
                  </label>
                </app-form-field>
              }
            }

            <!-- Kubeconfig: paste/upload YAML -->
            @if (formData.type === 'kubeconfig') {
              <app-form-field [label]="'datasources.form.kubeconfigLabel' | transloco" [required]="!editingId()">
                <app-textarea
                  size="sm"
                  class="mono"
                  [value]="kubeconfigContent"
                  (valueChange)="kubeconfigContent = $event"
                  [placeholder]="'datasources.form.kubeconfigPlaceholder' | transloco"
                  [rows]="8"
                  [disabled]="isSaving()"
                />
              </app-form-field>
              <div class="cred-file-actions">
                <input #kubeFileInput type="file" hidden accept=".yaml,.yml,.conf,application/x-yaml,text/yaml" (change)="onUploadFile($event, 'kubeconfig')" />
                <app-button size="sm" variant="secondary" type="button" [disabled]="isSaving()" (clicked)="kubeFileInput.click()">
                  <app-icon size="sm">attach_file</app-icon> {{ 'datasources.form.uploadFile' | transloco }}
                </app-button>
              </div>
              <div class="form-hint">{{ 'datasources.form.kubeconfigHint' | transloco }}</div>
              <div class="trust-notice">
                <app-icon size="sm">shield</app-icon>
                <div>
                  <strong>{{ 'datasources.form.trustNoticeTitle' | transloco }}.</strong>
                  {{ 'datasources.form.trustNotice' | transloco }}
                </div>
              </div>
            }

            <!-- SSH key: paste or generate -->
            @if (formData.type === 'ssh_key') {
              <app-form-field [label]="'datasources.form.sshKeyContentLabel' | transloco" [required]="!editingId()">
                <app-textarea
                  size="sm"
                  class="mono"
                  [value]="gitSshKey"
                  (valueChange)="gitSshKey = $event"
                  [placeholder]="'datasources.form.sshKeyContentPlaceholder' | transloco"
                  [rows]="6"
                  [disabled]="isSaving() || isGeneratingKey()"
                />
              </app-form-field>
              <div class="cred-file-actions ssh-key-actions">
                <input #sshFileInput type="file" hidden (change)="onUploadFile($event, 'ssh_key')" />
                <app-button size="sm" variant="secondary" type="button" [disabled]="isSaving() || isGeneratingKey()" (clicked)="sshFileInput.click()">
                  <app-icon size="sm">attach_file</app-icon> {{ 'datasources.form.uploadFile' | transloco }}
                </app-button>
                @if (!showGenerateConfirm()) {
                  <app-button
                    size="sm"
                    variant="secondary"
                    type="button"
                    [disabled]="isSaving() || isGeneratingKey()"
                    (clicked)="onGenerateSshKeyClick()"
                  >
                    @if (isGeneratingKey()) {
                      <app-spinner size="sm" />
                      {{ 'datasources.form.sshGenerateBusy' | transloco }}
                    } @else {
                      {{ 'datasources.form.sshGenerate' | transloco }}
                    }
                  </app-button>
                } @else {
                  <span class="confirm-text">{{ 'datasources.form.sshGenerateConfirm' | transloco }}</span>
                  <app-button size="sm" variant="primary" type="button" (clicked)="confirmGenerateSshKey()">
                    {{ 'datasources.form.sshGenerateReplace' | transloco }}
                  </app-button>
                  <app-button size="sm" variant="secondary" type="button" (clicked)="cancelGenerateSshKey()">
                    {{ 'datasources.form.cancel' | transloco }}
                  </app-button>
                }
              </div>
              <div class="form-hint">{{ 'datasources.form.sshKeyHint' | transloco }}</div>
              <div class="form-row">
                <app-form-field class="flex-1" [label]="'datasources.form.sshHostLabel' | transloco">
                  <app-input
                    size="sm"
                    [value]="sshHost"
                    (valueChange)="onSshEndpointChange('host', $event)"
                    placeholder="bastion.example.com"
                    [disabled]="isSaving()"
                  />
                </app-form-field>
                <app-form-field class="flex-1" [label]="'datasources.form.sshUserLabel' | transloco">
                  <app-input
                    size="sm"
                    [value]="sshUser"
                    (valueChange)="sshUser = $event"
                    placeholder="deploy"
                    [disabled]="isSaving() || !sshHost.trim()"
                  />
                </app-form-field>
                <app-form-field [label]="'datasources.form.sshPortLabel' | transloco">
                  <app-input
                    size="sm"
                    [value]="sshPort"
                    (valueChange)="onSshEndpointChange('port', $event)"
                    placeholder="22"
                    [disabled]="isSaving() || !sshHost.trim()"
                  />
                </app-form-field>
              </div>
              @if (sshHost.trim()) {
                <app-form-field [label]="'datasources.form.sshKnownHostsLabel' | transloco">
                  <app-textarea
                    size="sm"
                    class="mono"
                    [value]="sshKnownHosts"
                    (valueChange)="sshKnownHosts = $event"
                    placeholder="ssh-ed25519 AAAA..."
                    [rows]="2"
                    [disabled]="isSaving()"
                  />
                </app-form-field>
              }
              <div class="form-hint">{{ 'datasources.form.sshHostHint' | transloco }}</div>
              <div class="trust-notice">
                <app-icon size="sm">shield</app-icon>
                <div>
                  <strong>{{ 'datasources.form.sshAgentNoticeTitle' | transloco }}.</strong>
                  {{ 'datasources.form.sshAgentNotice' | transloco }}
                </div>
              </div>
            }

            <!-- Generic file: repeatable editor -->
            @if (formData.type === 'generic_file') {
              <app-form-field [label]="'datasources.form.credFilesLabel' | transloco">
                <div class="generic-files-editor">
                  @for (gf of genericFiles; track $index) {
                    <div class="generic-file-card">
                      <div class="form-row">
                        <app-form-field class="flex-1" [label]="'datasources.form.credFileNameLabel' | transloco">
                          <app-input
                            size="sm"
                            [value]="gf.name"
                            (valueChange)="gf.name = $event"
                            [placeholder]="'datasources.form.credFileNamePlaceholder' | transloco"
                            [disabled]="isSaving()"
                          />
                        </app-form-field>
                        <app-form-field class="flex-1" [label]="'datasources.form.credFileTargetPathLabel' | transloco" [required]="true">
                          <app-input
                            size="sm"
                            class="mono"
                            [value]="gf.target_path"
                            (valueChange)="gf.target_path = $event"
                            [placeholder]="'datasources.form.credFileTargetPathPlaceholder' | transloco"
                            [disabled]="isSaving()"
                          />
                        </app-form-field>
                      </div>
                      <app-form-field [label]="'datasources.form.credFileContentsLabel' | transloco" [required]="true">
                        <app-textarea
                          size="sm"
                          class="mono"
                          [value]="gf.contents"
                          (valueChange)="gf.contents = $event"
                          [placeholder]="'datasources.form.credFileContentsPlaceholder' | transloco"
                          [rows]="5"
                          [disabled]="isSaving()"
                        />
                      </app-form-field>
                      <div class="form-row">
                        <app-form-field [label]="'datasources.form.credFileModeLabel' | transloco">
                          <app-input
                            size="sm"
                            class="mono"
                            [value]="gf.mode"
                            (valueChange)="gf.mode = $event"
                            [placeholder]="'datasources.form.credFileModePlaceholder' | transloco"
                            [disabled]="isSaving()"
                          />
                        </app-form-field>
                        <app-form-field class="flex-1" [label]="'datasources.form.credFileEnvVarLabel' | transloco" [optional]="'datasources.form.optional' | transloco">
                          <app-input
                            size="sm"
                            class="mono"
                            [value]="gf.env_var"
                            (valueChange)="gf.env_var = $event"
                            [placeholder]="'datasources.form.credFileEnvVarPlaceholder' | transloco"
                            [disabled]="isSaving()"
                          />
                        </app-form-field>
                        <div class="generic-file-card-actions">
                          <input #gfFileInput type="file" hidden (change)="onUploadFile($event, { file: $index })" />
                          <app-button size="sm" variant="ghost" type="button" [disabled]="isSaving()" (clicked)="gfFileInput.click()">
                            <app-icon size="sm">attach_file</app-icon> {{ 'datasources.form.uploadFile' | transloco }}
                          </app-button>
                          <app-icon-button
                            variant="danger"
                            size="sm"
                            [ariaLabel]="'datasources.form.credFileRemoveTooltip' | transloco"
                            [tooltip]="'datasources.form.credFileRemoveTooltip' | transloco"
                            [disabled]="isSaving()"
                            (clicked)="removeGenericFile($index)"
                          >
                            <app-icon size="sm">close</app-icon>
                          </app-icon-button>
                        </div>
                      </div>
                    </div>
                  }
                  <app-button
                    size="sm"
                    variant="ghost"
                    class="btn-add-env"
                    [disabled]="isSaving() || genericFiles.length >= 5"
                    (clicked)="addGenericFile()"
                  >
                    <app-icon size="sm">add</app-icon> {{ 'datasources.form.credFilesAdd' | transloco }}
                  </app-button>
                </div>
              </app-form-field>
              <div class="form-hint">{{ 'datasources.form.credFileGenericHint' | transloco }}</div>
              <div class="trust-notice">
                <app-icon size="sm">shield</app-icon>
                <div>
                  <strong>{{ 'datasources.form.trustNoticeTitle' | transloco }}.</strong>
                  {{ 'datasources.form.trustNotice' | transloco }}
                </div>
              </div>
            }
            }

            <!-- Policy controls are rollout-gated. Older orchestrators keep
                 legacy connector CRUD without receiving unknown fields. -->
            @if (capabilities.datasourceScopeAutoAttachAvailable()) {
              <section class="availability-section" aria-labelledby="ds-availability-title">
              <div class="availability-heading" id="ds-availability-title">
                {{ 'datasources.form.availabilityTitle' | transloco }}
              </div>
              @if (isNativeProjectConnector()) {
                <div class="native-policy">
                  <app-icon size="sm">lock</app-icon>
                  <span>
                    <strong>{{ 'datasources.form.nativeProjectPolicy' | transloco }}</strong>
                    <small>{{ 'datasources.form.nativeProjectPolicyHint' | transloco }}</small>
                  </span>
                </div>
              } @else {
                <label class="availability-option">
                  <input
                    type="radio"
                    name="ds-scope-mode"
                    [checked]="formData.scope_mode === 'all'"
                    (change)="onScopeModeChange('all')"
                    [disabled]="isSaving() || scopeTargetsLoading()"
                  >
                  <span>
                    <strong>{{ 'datasources.form.scopeEverywhere' | transloco }}</strong>
                    <small>{{ 'datasources.form.scopeEverywhereHint' | transloco }}</small>
                  </span>
                </label>
                <label class="availability-option">
                  <input
                    type="radio"
                    name="ds-scope-mode"
                    [checked]="formData.scope_mode === 'projects'"
                    (change)="onScopeModeChange('projects')"
                    [disabled]="isSaving() || scopeTargetsLoading()"
                  >
                  <span>
                    <strong>{{ 'datasources.form.scopeProjects' | transloco }}</strong>
                    <small>{{ 'datasources.form.scopeProjectsHint' | transloco }}</small>
                  </span>
                </label>

                @if (scopeTargetsLoading()) {
                  <div class="scope-load-state"><app-spinner size="sm" /> {{ 'datasources.form.projectsLoading' | transloco }}</div>
                } @else if (scopeTargetsError()) {
                  <div class="scope-error" role="alert">
                    <span>{{ 'datasources.form.projectsLoadFailed' | transloco }}</span>
                    <app-button size="sm" variant="secondary" (clicked)="loadScopeTargets(true)">
                      {{ 'datasources.form.retry' | transloco }}
                    </app-button>
                  </div>
                } @else if (formData.scope_mode === 'projects') {
                  <div class="project-picker">
                    <app-input
                      size="sm"
                      [value]="projectSearch()"
                      (valueChange)="onProjectSearch($event)"
                      [placeholder]="'datasources.form.projectsSearch' | transloco"
                      [disabled]="isSaving()"
                    />
                    @if (selectedScopeTargets().length > 0) {
                      <div class="selected-project-chips">
                        @for (project of selectedScopeTargets(); track project.id) {
                          <app-chip
                            size="sm"
                            [selectable]="false"
                            [disabled]="isSaving()"
                            [ariaLabel]="'datasources.form.removeSelectedProject' | transloco: {name: project.name | projectName: project.id}"
                            (clicked)="toggleScopeProject(project)"
                          >
                            {{ project.name | projectName: project.id }} <app-icon size="sm">close</app-icon>
                          </app-chip>
                        }
                      </div>
                    }
                    <div class="project-options">
                      @for (project of scopeTargets(); track project.id) {
                        <label class="project-option" [class.retained-only]="project.retained_only">
                          <input
                            type="checkbox"
                            [checked]="formProjectIds().has(project.id)"
                            (change)="toggleScopeProject(project)"
                            [disabled]="isSaving() || (!project.addable && !formProjectIds().has(project.id))"
                          >
                          <span>{{ project.name | projectName: project.id }}</span>
                          @if (project.retained_only) {
                            <small>{{ 'datasources.form.projectRetainedOnly' | transloco }}</small>
                          }
                        </label>
                      }
                      @if (scopeTargets().length === 0) {
                        <span class="scope-empty">{{ 'datasources.form.projectsEmpty' | transloco }}</span>
                      }
                    </div>
                    @if (scopeTargetsNextCursor()) {
                      <app-button size="sm" variant="ghost" (clicked)="loadMoreScopeTargets()">
                        {{ 'datasources.catalog.loadMore' | transloco }}
                      </app-button>
                    }
                    <span class="scope-count">
                      {{ 'datasources.form.projectsSelected' | transloco: {count: formProjectIds().size} }}
                    </span>
                  </div>
                }

                <label class="auto-attach-option">
                  <input
                    type="checkbox"
                    [checked]="formData.auto_attach"
                    (change)="formData.auto_attach = $any($event.target).checked"
                    [disabled]="isSaving() || scopeTargetsLoading()"
                  >
                  <span>
                    <strong>{{ 'datasources.form.autoAttach' | transloco }}</strong>
                    <small>{{ 'datasources.form.autoAttachHint' | transloco }}</small>
                  </span>
                </label>
                @if (formData.auto_attach && formData.scope_mode) {
                  <div class="impact-summary">
                    {{ (formData.scope_mode === 'all'
                      ? 'datasources.form.autoImpactAll'
                      : 'datasources.form.autoImpactProjects')
                      | transloco: {count: formProjectIds().size} }}
                  </div>
                }
              }
              </section>
            }

            <!-- Visibility (publish) — rendered only with the public_datasources
                 capability; the server enforces regardless. Email is never
                 publishable (the server rejects is_global for mailboxes). -->
            @if (capabilities.canPublishDatasources() && formData.type === 'email') {
              <div class="credential-retain-hint">
                {{ 'datasources.form.emailNotPublishableHint' | transloco }}
              </div>
            }
            @if (capabilities.canPublishDatasources() && formData.type !== 'email' && formData.type !== 'credentials') {
              <div class="form-row">
                <app-form-field
                  class="flex-1"
                  [label]="'datasources.form.visibilityLabel' | transloco"
                >
                  <div class="visibility-controls">
                    <label class="visibility-toggle">
                      <input
                        type="checkbox"
                        [checked]="formData.is_global"
                        (change)="formData.is_global = $any($event.target).checked"
                        [disabled]="isSaving()"
                      >
                      {{ 'datasources.form.visibilityPublic' | transloco }}
                    </label>
                  </div>
                </app-form-field>
              </div>
            }

            <!-- The creator's read-only tag (connector drivers decisions 31
                 and 32), for every connector and not only a public one: it
                 decides the tools of everyone who uses the connector, so its
                 hint says that, and never that writes are impossible. Only
                 the levels the driver offers (its spec's access levels and
                 forced_read_only). Email's own tier choice stands in for it. -->
            @if (showsAccessChoice()) {
              <div class="form-row">
                <!-- Full width: the hint below the choice is a sentence. -->
                <app-form-field
                  class="flex-1"
                  [label]="'datasources.form.accessLabel' | transloco"
                  [hint]="accessHintKey() | transloco"
                >
                  <div class="access-radio">
                    @if (offersReadOnly()) {
                      <label data-access="read_only">
                        <input type="radio" name="ds-access"
                          [checked]="formReadOnly()"
                          (change)="formData.read_only = true"
                          [disabled]="isSaving() || !offersReadWrite()">
                        {{ 'datasources.form.accessReadOnly' | transloco }}
                      </label>
                    }
                    @if (offersReadWrite()) {
                      <label data-access="read_write">
                        <input type="radio" name="ds-access"
                          [checked]="!formReadOnly()"
                          (change)="formData.read_only = false"
                          [disabled]="isSaving() || !offersReadOnly()">
                        {{ 'datasources.form.accessReadWrite' | transloco }}
                      </label>
                    }
                  </div>
                </app-form-field>
              </div>
            }

            @if (supportsToolSelection()) {
              <app-mcp-tool-picker [picker]="picker" [busy]="isTesting()" [disabled]="isSaving()"
                [canLoad]="canLoadMcpTools()" (loadTools)="loadMcpTools()" />
            }

            <!-- MCP connectors (remote and managed): what a question the
                 server asks mid-call gets by itself. "Follow the default"
                 stores nothing, so a change of the installation default
                 moves this connector too. -->
            @if (isMcpForm()) {
              <div class="form-row">
                <app-form-field
                  class="flex-1"
                  [label]="'datasources.form.serverQuestionsLabel' | transloco"
                  [hint]="'datasources.form.serverQuestionsHint' | transloco"
                >
                  <div class="access-radio server-questions-radio" data-testid="server-questions">
                    <label data-server-questions="inherit">
                      <input type="radio" name="ds-server-questions"
                        [checked]="formData.serverQuestions === 'inherit'"
                        (change)="formData.serverQuestions = 'inherit'"
                        [disabled]="isSaving()">
                      {{ serverQuestionsInheritKey() | transloco }}
                    </label>
                    <label data-server-questions="decline">
                      <input type="radio" name="ds-server-questions"
                        [checked]="formData.serverQuestions === 'decline'"
                        (change)="formData.serverQuestions = 'decline'"
                        [disabled]="isSaving()">
                      {{ 'datasources.form.serverQuestionsDecline' | transloco }}
                    </label>
                    <label data-server-questions="accept">
                      <input type="radio" name="ds-server-questions"
                        [checked]="formData.serverQuestions === 'accept'"
                        (change)="formData.serverQuestions = 'accept'"
                        [disabled]="isSaving()">
                      {{ 'datasources.form.serverQuestionsAccept' | transloco }}
                    </label>
                  </div>
                </app-form-field>
              </div>
            }
          </div>

          <div class="form-footer-bar">
            <div class="form-actions">
              @if (formTestAvailable()) {
                <app-button
                  variant="secondary"
                  size="sm"
                  [loading]="isTesting()"
                  [disabled]="!canTestFromForm()"
                  (clicked)="testFromForm()"
                >
                  @if (isTesting()) {
                    {{ 'datasources.form.testing' | transloco }}
                  } @else {
                    <app-icon size="sm">cable</app-icon> {{ 'datasources.form.test' | transloco }}
                  }
                </app-button>
              }
              <app-button
                variant="secondary"
                size="sm"
                [disabled]="isSaving()"
                (clicked)="closeForm()"
              >
                {{ 'datasources.form.cancel' | transloco }}
              </app-button>
              <app-button
                variant="primary"
                size="sm"
                [loading]="isSaving()"
                [disabled]="!canSave()"
                (clicked)="saveForm()"
              >
                @if (isSaving()) {
                  {{ 'datasources.form.saving' | transloco }}
                } @else {
                  {{ (editingId() ? 'datasources.form.update' : 'datasources.form.create') | transloco }}
                }
              </app-button>
            </div>

            @if (formTestResult()) {
              <div
                class="test-result"
                [class.test-ok]="formTestResult()!.status === 'ok'"
                [class.test-error]="formTestResult()!.status === 'error'"
                [class.test-unsupported]="formTestResult()!.status === 'unsupported'"
              >
                <app-icon size="sm">{{ testResultIcon(formTestResult()!) }}</app-icon>
                {{ formTestResult()!.message }}
              </div>
              @if (formData.type === 'email' && formTestResult()?.details?.pin; as pin) {
                <p class="form-hint" style="overflow-wrap:anywhere">
                  {{ pin.host }} · {{ pin.port }} · SHA-256 {{ formTestResult()?.details?.fingerprint }}
                </p>
                <p class="form-hint">{{ 'datasources.form.emailVerifyPin' | transloco }}</p>
                <app-button size="sm" type="button" variant="secondary" (clicked)="trustMailCertificate()">
                  {{ 'datasources.form.emailTrust' | transloco }}
                </app-button>
              }
              @if (testedHostKeyToPin(); as hostKey) {
                <div class="ssh-key-actions">
                  <app-button size="sm" variant="secondary" type="button" [disabled]="isSaving()" (clicked)="pinTestedHostKey(hostKey)">
                    <app-icon size="sm">push_pin</app-icon> {{ 'datasources.form.sshPinHostKey' | transloco }}
                  </app-button>
                </div>
              }
            }
          </div>
        </div>
      }

      <!-- Loading State -->
      @if (isLoading() && filteredDatasources().length === 0 && !showForm() && !showKept()) {
        <div class="center-state">
          <app-spinner size="lg" tone="accent" />
          <span>{{ 'datasources.table.loading' | transloco }}</span>
        </div>
      }

      <!-- Your connectors. With the kept ones shown below, a heading tells
           the two lists apart and an empty one is a single line. -->
      @if (showKept() && !showForm()) {
        <h2 class="list-title" data-own-title>{{ 'datasources.kept.yoursTitle' | transloco }}</h2>
      }
      @if (!isLoading() && filteredDatasources().length === 0 && !showForm()) {
        @if (showKept()) {
          <p class="list-empty" data-empty [attr.data-empty-kind]="emptyKind()">
            {{ 'datasources.empty.' + emptyKind() + '.title' | transloco }}
          </p>
        } @else {
          <!-- Nothing matches the filters, or nothing made yet (the one case
               that offers to make the first). -->
          <div class="center-state" data-empty [attr.data-empty-kind]="emptyKind()">
            <app-icon size="inherit" class="empty-icon">{{ emptyKind() === 'filtered' ? 'filter_alt_off' : 'cable' }}</app-icon>
            <span class="empty-title">{{ 'datasources.empty.' + emptyKind() + '.title' | transloco }}</span>
            <span class="hint">{{ 'datasources.empty.' + emptyKind() + '.hint' | transloco }}</span>
            @if (emptyKind() === 'filtered') {
              <app-button variant="secondary" size="sm" (clicked)="clearFilters()">
                {{ 'datasources.catalog.clearFilters' | transloco }}
              </app-button>
            } @else {
              <app-button
                variant="primary"
                size="sm"
                [disabled]="!capabilities.canCreateDatasources()"
                (clicked)="openCreateForm()"
              >
                {{ 'datasources.new' | transloco }}
              </app-button>
            }
          </div>
        }
      }

      @if (filteredDatasources().length > 0) {
        <div class="table-container">
          <div class="table-inner">
            <table class="ds-table app-table" data-own-table>
              <thead>
                <tr>
                  <th>{{ 'datasources.table.colName' | transloco }}</th>
                  <th class="col-url">{{ 'datasources.table.colUrl' | transloco }}</th>
                  <th class="col-scope">{{ 'datasources.table.colVisibility' | transloco }}</th>
                  @if (capabilities.datasourceScopeAutoAttachAvailable()) {
                    <th class="col-availability">{{ 'datasources.table.colAvailability' | transloco }}</th>
                  }
                  <th class="col-actions"><span class="sr-only">{{ 'datasources.table.colActions' | transloco }}</span></th>
                </tr>
              </thead>
              <tbody>
                @for (ds of filteredDatasources(); track ds.id) {
                  <ng-container *ngTemplateOutlet="connectorRow; context: {$implicit: ds, kept: false}" />
                }
              </tbody>
            </table>
            @if (capabilities.datasourceScopeAutoAttachAvailable() && catalogNextCursor()) {
              <div class="load-more-row">
                <app-button variant="secondary" size="sm" [loading]="isLoadingMore()" (clicked)="loadMoreCatalog()">
                  {{ 'datasources.catalog.loadMore' | transloco }}
                </app-button>
              </div>
            }
          </div>
        </div>
      }

      <!-- What SRW keeps for projects and people, one group per project
           (main_cloud_as_connectors: every folder an execution receives is a
           connector its user can see). -->
      @if (showKept() && !showForm()) {
        <section class="kept-section" data-kept-section>
          <h2 class="list-title">{{ 'datasources.kept.title' | transloco }}</h2>
          <p class="list-hint">{{ 'datasources.kept.hint' | transloco }}</p>
          @if (keptLoading() && keptRows().length === 0) {
            <div class="list-empty"><app-spinner size="sm" /></div>
          } @else if (keptGroups().length === 0) {
            <p class="list-empty" data-kept-empty>{{ 'datasources.kept.none' | transloco }}</p>
          } @else {
            <div class="table-container">
              <div class="table-inner">
                <table class="ds-table app-table" data-kept-table>
                  <thead>
                <tr>
                  <th>{{ 'datasources.table.colName' | transloco }}</th>
                  <th class="col-url">{{ 'datasources.table.colUrl' | transloco }}</th>
                  <th class="col-scope">{{ 'datasources.table.colVisibility' | transloco }}</th>
                  @if (capabilities.datasourceScopeAutoAttachAvailable()) {
                    <th class="col-availability">{{ 'datasources.table.colAvailability' | transloco }}</th>
                  }
                  <th class="col-actions"><span class="sr-only">{{ 'datasources.table.colActions' | transloco }}</span></th>
                </tr>
              </thead>
                  @for (group of keptGroups(); track group.key) {
                    <tbody [attr.data-kept-group]="group.key">
                      <tr class="group-row">
                        <th [attr.colspan]="columnCount()" scope="colgroup">
                          @if (group.projectId) {
                            <a class="group-link" [routerLink]="['/projects', group.projectId]">{{ group.label }}</a>
                          } @else {
                            {{ group.labelKey | transloco }}
                          }
                        </th>
                      </tr>
                      @for (ds of group.rows; track ds.id) {
                        <ng-container *ngTemplateOutlet="connectorRow; context: {$implicit: ds, kept: true}" />
                      }
                    </tbody>
                  }
                </table>
                @if (capabilities.datasourceScopeAutoAttachAvailable() && keptNextCursor()) {
                  <div class="load-more-row">
                    <app-button variant="secondary" size="sm" [loading]="keptLoadingMore()" (clicked)="loadMoreKept()">
                      {{ 'datasources.catalog.loadMore' | transloco }}
                    </app-button>
                  </div>
                }
              </div>
            </div>
          }
        </section>
      }
    </div>

    <!-- One row of either list. -->
    <ng-template #connectorRow let-ds let-kept="kept">
      <tr>
        <!-- One cell says what the connector is: its icon, its
             name with the type beside it, then what it is for. -->
        <td class="name-cell">
          <div class="name-row">
          <span class="ds-icon" [attr.data-type]="ds.type">
            <app-icon size="md">{{ getTypeIcon(ds.type) }}</app-icon>
          </span>
          <div class="name-text">
          <span class="ds-title">
            <!-- A connector SRW keeps is named for what it is to its
                 project; its stored name repeats the project's and carries
                 an id. -->
            @if (kept) {
              <span class="ds-name" [title]="ds.name">{{ typeLabelKey(ds) | transloco }}</span>
            } @else {
              <span class="ds-name">{{ ds.name }}</span>
              @if (ds.tool_name && ds.tool_name !== ds.name) {
                <span class="ds-tool-name" data-tool-name-shown [title]="'datasources.form.toolNameLabel' | transloco">
                  {{ 'datasources.toolNameShown' | transloco: {name: ds.tool_name} }}
                </span>
              }
              <span class="ds-type">{{ typeLabelKey(ds) | transloco }}</span>
            }
          </span>
          @if (ds.description) {
            <span class="ds-desc">{{ ds.description }}</span>
          }
          @if (ds.tool_selection; as selection) {
            <span class="ds-desc">
              {{ (selection.mode === 'all' ? 'datasources.form.tools.all' : 'datasources.form.tools.count') | transloco: {count: selection.names.length} }}
              @if (selection.names.length) { · {{ selection.names.join(', ') }} }
            </span>
          }
          @if (ds.driver_env_names?.length) {
            <span class="ds-desc" data-driver-env>
              {{ 'datasources.driverEnvNames' | transloco }}
              <code>{{ ds.driver_env_names!.join(', ') }}</code>
            </span>
          }
          @if (ds.type === 'kb' && indexStatuses()[ds.id]; as indexStatus) {
            <div class="index-status-row">
              <app-badge [tone]="indexStatusTone(indexStatus.status)" size="xs">
                {{ indexStatusLabel(indexStatus) }}
              </app-badge>
              @if (indexStatus.status === 'indexing' && indexStatus.notes_total) {
                <span
                  class="index-progress"
                  [title]="
                    'datasources.table.indexProgressTitle'
                      | transloco
                        : {
                            done: indexStatus.notes_done ?? 0,
                            total: indexStatus.notes_total
                          }
                  "
                >
                  <span class="index-progress-count">
                    {{ indexStatus.notes_done ?? 0 }}/{{ indexStatus.notes_total }}
                  </span>
                  <span class="index-progress-track">
                    <span
                      class="index-progress-fill"
                      [style.width.%]="indexProgressPercent(indexStatus)"
                    ></span>
                  </span>
                </span>
              }
              @if (indexStatus.last_success_at) {
                <span
                  class="index-status-detail"
                  [title]="indexStatus.last_success_at"
                >
                  {{ 'datasources.table.lastSuccess' | transloco }}:
                  {{ formatIndexDate(indexStatus.last_success_at) }}
                </span>
              }
              @if (indexStatus.last_error) {
                <span
                  class="index-status-error"
                  [title]="redactIndexError(indexStatus.last_error)"
                >
                  {{ redactIndexError(indexStatus.last_error) }}
                </span>
              }
            </div>
            @if (indexAdvisory(indexStatus); as advisory) {
              <div class="index-status-advisory" data-index-advisory [title]="advisory">
                {{ advisory }}
              </div>
            }
          }
          @if (viewport.isMobile()) {
            <!-- Visibility and availability, whose columns a phone hides. -->
            <div class="ds-scope-row">
            <app-badge class="ds-scope-inline" [tone]="scopeTone(ds)" size="xs">
              {{ scopeLabelKey(ds) | transloco }}
            </app-badge>
            @if (ds.is_global && isPublicReadWrite(ds)) {
              <app-badge class="ds-scope-inline" tone="warning" size="xs">
                {{ 'datasources.table.badgeRw' | transloco }}
              </app-badge>
            } @else if (isPrivateReadOnly(ds)) {
              <app-badge class="ds-scope-inline" tone="info" size="xs" data-creator-read-only>
                {{ 'datasources.table.badgeRo' | transloco }}
              </app-badge>
            }
            @if (capabilities.datasourceScopeAutoAttachAvailable()) {
              <app-badge class="ds-scope-inline" [tone]="availabilityTone(ds)" size="xs">
                {{ availabilityLabel(ds) }}
              </app-badge>
              @if (isOwnedByCurrentUser(ds) && ds.auto_attach) {
                <app-badge class="ds-scope-inline" tone="accent" size="xs">
                  {{ 'datasources.table.badgeAuto' | transloco }}
                </app-badge>
              }
            }
            </div>
          }
          </div>
          </div>
        </td>
        <td class="url-cell mono col-url">{{ ds.connection_url ? maskUrl(ds.connection_url) : '—' }}</td>
        <td class="col-scope">
          <app-badge [tone]="scopeTone(ds)" size="xs">
            {{ scopeLabelKey(ds) | transloco }}
          </app-badge>
          @if (ds.is_global && isPublicReadWrite(ds)) {
            <app-badge tone="warning" size="xs">
              {{ 'datasources.table.badgeRw' | transloco }}
            </app-badge>
          } @else if (isPrivateReadOnly(ds)) {
            <app-badge tone="info" size="xs" data-creator-read-only>
              {{ 'datasources.table.badgeRo' | transloco }}
            </app-badge>
          }
        </td>
        @if (capabilities.datasourceScopeAutoAttachAvailable()) {
          <td class="col-availability">
            <app-badge [tone]="availabilityTone(ds)" size="xs">
              {{ availabilityLabel(ds) }}
            </app-badge>
            @if (isOwnedByCurrentUser(ds) && ds.auto_attach) {
              <app-badge tone="accent" size="xs">
                {{ 'datasources.table.badgeAuto' | transloco }}
              </app-badge>
            }
          </td>
        }
        <td class="actions-cell">
          @if (canManage(ds) && viewport.isMobile()) {
            <!-- Mobile: collapse the row actions into a ⋯ overflow menu so the
                 cell is just the kebab and the table fits without h-scroll
                 (mirrors the Jobs list). -->
            <app-icon-button
              variant="ghost"
              size="sm"
              [ariaLabel]="'datasources.table.moreActions' | transloco"
              [loading]="testingIds().has(ds.id) || reindexingIds().has(ds.id)"
              [appMenuTrigger]="rowMenu"
              menuPlacement="bottom-end"
            >
              <app-icon size="sm">more_vert</app-icon>
            </app-icon-button>
            <app-menu #rowMenu>
              <app-menu-item (activated)="testDatasource(ds.id)">
                {{ 'datasources.table.testTooltip' | transloco }}
              </app-menu-item>
              @if (ds.type === 'kb') {
                <app-menu-item (activated)="reindexDatasource(ds)">
                  {{ 'datasources.table.reindexTooltip' | transloco }}
                </app-menu-item>
              }
              @if (ds.type === 'kb') {
                <app-menu-item (activated)="reindexDatasource(ds, true)">
                  {{ 'datasources.table.fullReindexTooltip' | transloco }}
                </app-menu-item>
              }
              @if (canEditRow(ds)) {
                <app-menu-item (activated)="openEditForm(ds)">
                  {{ 'datasources.table.editTooltip' | transloco }}
                </app-menu-item>
              }
              @if (canDeleteRow(ds)) {
                <app-menu-item tone="danger" (activated)="deleteDatasource(ds)">
                  {{ 'datasources.table.deleteTooltip' | transloco }}
                </app-menu-item>
              }
            </app-menu>
          } @else if (canManage(ds)) {
            <!-- Two actions in view, the rest behind one menu: a
                 knowledge base used to show five icons in a row. -->
            <app-icon-button
              variant="ghost"
              size="sm"
              [ariaLabel]="'datasources.table.testTooltip' | transloco"
              [tooltip]="'datasources.table.testTooltip' | transloco"
              [loading]="testingIds().has(ds.id)"
              (clicked)="testDatasource(ds.id)"
            >
              <app-icon size="sm">cable</app-icon>
            </app-icon-button>
            @if (canEditRow(ds)) {
              <app-icon-button
                variant="ghost"
                size="sm"
                [ariaLabel]="'datasources.table.editTooltip' | transloco"
                [tooltip]="'datasources.table.editTooltip' | transloco"
                (clicked)="openEditForm(ds)"
              >
                <app-icon size="sm">edit</app-icon>
              </app-icon-button>
            }
            @if (hasRowMenu(ds)) {
              <app-icon-button
                variant="ghost"
                size="sm"
                data-row-menu
                [ariaLabel]="'datasources.table.moreActions' | transloco"
                [tooltip]="'datasources.table.moreActions' | transloco"
                [loading]="reindexingIds().has(ds.id)"
                [appMenuTrigger]="rowMoreMenu"
                menuPlacement="bottom-end"
              >
                <app-icon size="sm">more_vert</app-icon>
              </app-icon-button>
              <!-- One item per block: a block with two roots is
                   not projected into the menu. -->
              <app-menu #rowMoreMenu>
                @if (ds.type === 'kb') {
                  <app-menu-item (activated)="reindexDatasource(ds)">
                    {{ 'datasources.table.reindexTooltip' | transloco }}
                  </app-menu-item>
                }
                @if (ds.type === 'kb') {
                  <app-menu-item (activated)="reindexDatasource(ds, true)">
                    {{ 'datasources.table.fullReindexTooltip' | transloco }}
                  </app-menu-item>
                }
                @if (canDeleteRow(ds)) {
                  <app-menu-item tone="danger" (activated)="deleteDatasource(ds)">
                    {{ 'datasources.table.deleteTooltip' | transloco }}
                  </app-menu-item>
                }
              </app-menu>
            }
          }
          <!-- SRW provisions and manages a platform-owned row
               (a project's knowledge base or cloud folder, a
               user's own): nobody deletes or re-points it here. -->
          @if (managedLabelKey(ds); as managedKey) {
            <span
              class="managed-note"
              data-managed
              role="img"
              [attr.aria-label]="managedKey | transloco"
              [title]="managedKey | transloco"
            >
              <app-icon size="sm">lock</app-icon>
            </span>
          }

          @if (canManage(ds) && testResults()[ds.id]; as result) {
            <span
              class="inline-test"
              [class.test-ok]="result.status === 'ok'"
              [class.test-error]="result.status === 'error'"
              [class.test-unsupported]="result.status === 'unsupported'"
              title="{{ result.message }}"
            >
              <app-icon size="sm">{{ testResultIcon(result) }}</app-icon>
            </span>
          }
        </td>
      </tr>
    </ng-template>

    <!-- Delete confirmation: the name typed, as for a read-write publish. -->
    <app-confirm-name-dialog
      [open]="pendingDelete() !== null"
      [title]="'datasources.deleteDialog.title' | transloco: { name: pendingDelete()?.name ?? '' }"
      [message]="'datasources.deleteDialog.message' | transloco"
      [requiredName]="pendingDelete()?.name ?? null"
      [namePrompt]="'datasources.deleteDialog.namePrompt' | transloco"
      [confirmLabel]="'datasources.deleteDialog.confirm' | transloco"
      [cancelLabel]="'datasources.deleteDialog.cancel' | transloco"
      confirmVariant="danger"
      (confirmed)="confirmDelete()"
      (dismissed)="pendingDelete.set(null)"
    />

    <!-- Publish confirmation (two tiers: warn / type-the-name) -->
    <app-confirm-name-dialog
      [open]="showPublishConfirm()"
      [title]="'datasources.publishDialog.title' | transloco"
      [message]="(publishConfirmName() !== null
        ? 'datasources.publishDialog.rwMessage'
        : 'datasources.publishDialog.message') | transloco"
      [requiredName]="publishConfirmName()"
      [namePrompt]="'datasources.publishDialog.namePrompt' | transloco"
      [confirmLabel]="'datasources.publishDialog.confirm' | transloco"
      [cancelLabel]="'datasources.publishDialog.cancel' | transloco"
      (confirmed)="onPublishConfirmed()"
      (dismissed)="showPublishConfirm.set(false)"
    />

    <!-- Generated SSH public-key dialog -->
    <app-dialog
      [open]="showPublicKeyDialog()"
      size="md"
      [title]="'datasources.sshKeyDialog.title' | transloco"
      (closed)="closePublicKeyDialog()"
    >
      <p class="public-key-intro">
        {{ 'datasources.sshKeyDialog.intro' | transloco }}
      </p>
      <div class="public-key-wrap">
        <pre class="public-key-block">{{ generatedPublicKey() }}</pre>
        <app-icon-button
          class="public-key-copy"
          size="sm"
          variant="ghost"
          [ariaLabel]="
            (publicKeyCopied()
              ? 'datasources.sshKeyDialog.copied'
              : 'datasources.sshKeyDialog.copy'
            ) | transloco
          "
          [tooltip]="
            (publicKeyCopied()
              ? 'datasources.sshKeyDialog.copied'
              : 'datasources.sshKeyDialog.copy'
            ) | transloco
          "
          (clicked)="copyPublicKey()"
        >
          <app-icon size="sm">{{
            publicKeyCopied() ? 'check' : 'content_copy'
          }}</app-icon>
        </app-icon-button>
      </div>
      <p class="public-key-hint">
        {{ 'datasources.sshKeyDialog.privateNote' | transloco }}
      </p>
      <ng-container appDialogActions>
        <app-button
          size="sm"
          [variant]="publicKeyCopied() ? 'success' : 'primary'"
          type="button"
          (clicked)="copyPublicKey()"
        >
          {{
            (publicKeyCopied()
              ? 'datasources.sshKeyDialog.copied'
              : 'datasources.sshKeyDialog.copy'
            ) | transloco
          }}
        </app-button>
        <app-button
          size="sm"
          variant="secondary"
          type="button"
          (clicked)="closePublicKeyDialog()"
        >
          {{ 'datasources.sshKeyDialog.done' | transloco }}
        </app-button>
      </ng-container>
    </app-dialog>
  `,
  styles: [
    `
      :host {
        display: block;
        height: 100%;
        overflow: hidden;
        /* The page gutter, the same 1.5rem the other Customize tabs use. */
        --ds-gutter: 1.5rem;
      }

      .ds-container {
        display: flex;
        flex-direction: column;
        height: 100%;
      }

      /* Browsing (no form open): the page scrolls as one, so the header, the
         cloud card and the filters scroll away and the list gets the whole
         height. Before, only the table scrolled, in whatever height the blocks
         above it left over (three rows on a 720px-tall window). With a form
         open the column stays fixed: the form panel is its own scroll region
         (see .form-panel). */
      .ds-container:not(.form-open) {
        overflow-y: auto;
      }

      /* Header: the same shape as the other Customize tabs (h1, actions at the
         right edge, filters on the row below). */
      .header-bar {
        display: flex;
        align-items: center;
        gap: 12px;
        padding: 1rem var(--ds-gutter) 0.75rem;
        flex-shrink: 0;
        flex-wrap: wrap;
      }

      .title {
        margin: 0;
      }

      .header-actions {
        display: flex;
        gap: 8px;
        margin-left: auto;
        align-items: center;
      }

      .drivers-link {
        display: inline-flex;
        align-items: center;
        gap: 4px;
        font-size: 12px;
        color: var(--text-secondary);
        text-decoration: none;
        white-space: nowrap;
      }

      .drivers-link:hover {
        color: var(--text-primary);
      }

      /* One responsive layout: the icon alone on a phone header. */
      @media (max-width: 640px) {
        .drivers-link-text {
          display: none;
        }
      }

      /* The filter bar (connector-filter-bar) on the page gutter. */
      .catalog-toolbar {
        display: block;
        padding: 0 var(--ds-gutter) 0.75rem;
        flex-shrink: 0;
      }

      /* A grid, so a control left alone on the last row keeps the width of
         the others instead of stretching across the page. */
      .catalog-filter-bar {
        display: grid;
        grid-template-columns: repeat(auto-fill, minmax(190px, 1fr));
        align-items: center;
        gap: 8px;
        margin: 0 var(--ds-gutter) 0.75rem;
        padding: 10px;
        border: 1px solid var(--border-hairline);
        border-radius: var(--radius-surface);
        background: var(--panel-bg);
        flex-shrink: 0;
      }

      .catalog-filter-bar > .catalog-project-filter {
        grid-column: span 2;
      }

      .catalog-filter-bar > app-select {
        min-width: 0;
      }

      /* The switch for what SRW keeps, under the selects, with its hint. */
      .kept-toggle {
        grid-column: 1 / -1;
        display: flex;
        flex-direction: column;
        gap: 2px;
        padding-top: 4px;
      }

      .kept-toggle__hint {
        margin: 0 0 0 26px;
        font-size: 12px;
        line-height: 1.45;
        color: var(--text-muted);
      }

      /* With what SRW keeps shown, each list has a heading. */
      .list-title {
        margin: 0;
        padding: 0.5rem var(--ds-gutter) 0.5rem;
        font-size: 15px;
        font-weight: 600;
        color: var(--text-primary);
        flex-shrink: 0;
      }

      .create-locked {
        display: flex;
        align-items: baseline;
        gap: 0.375rem;
        margin: 0 0 0.75rem;
        padding: 0 var(--ds-gutter);
        max-width: 78ch;
        font-size: 13px;
        line-height: 1.45;
        color: var(--text-muted);
      }

      .list-hint {
        margin: -0.25rem 0 0.75rem;
        padding: 0 var(--ds-gutter);
        max-width: 78ch;
        font-size: 13px;
        line-height: 1.45;
        color: var(--text-muted);
      }

      .list-empty {
        margin: 0 0 1rem;
        padding: 0 var(--ds-gutter);
        font-size: 13px;
        color: var(--text-muted);
      }

      .kept-section {
        display: flex;
        flex-direction: column;
        flex-shrink: 0;
        margin-top: 0.75rem;
      }

      /* A group of the kept list: the project's name over its rows. Not the
         column headers' small capitals; it reads as a sub-heading. */
      .ds-table .group-row th {
        text-align: left;
        padding: 14px 12px 6px;
        font-size: 13px;
        font-weight: 600;
        letter-spacing: normal;
        text-transform: none;
        color: var(--text-primary);
        background: transparent;
        border-bottom: 1px solid var(--border-hairline);
      }

      .group-link {
        color: inherit;
        text-decoration: none;
      }

      .group-link:hover {
        color: var(--accent-color);
        text-decoration: underline;
      }

      .group-link:focus-visible {
        outline: 2px solid var(--accent-color);
        outline-offset: 2px;
        border-radius: var(--radius-tag);
      }

      /* Authoring: the form has the page. The browse controls filter a list
         the open form has taken the place of, so they step aside (they keep
         their state) and return when it closes. */
      .form-open app-cloud-root-card,
      .form-open .catalog-toolbar,
      .form-open .catalog-filter-bar,
      .form-open .table-container {
        display: none;
      }

      .sr-only {
        position: absolute;
        width: 1px;
        height: 1px;
        overflow: hidden;
        clip: rect(0 0 0 0);
        white-space: nowrap;
      }

      .catalog-project-filter {
        display: flex;
        align-items: center;
        gap: 6px;
        min-width: 0;
      }

      .catalog-project-filter app-input,
      .catalog-project-filter app-select { min-width: 0; flex: 1 1 0; }

      /* Messages */
      .msg {
        display: flex;
        align-items: center;
        justify-content: space-between;
        padding: 8px 12px;
        margin: 8px var(--ds-gutter) 0;
        border-radius: var(--radius-control);
        font-size: 12px;
        flex-shrink: 0;
      }

      .success-msg {
        background: var(--success-tint);
        border: 1px solid var(--success-tint);
        color: var(--success);
      }

      .error-msg {
        background: var(--danger-tint);
        border: 1px solid var(--danger-tint);
        color: var(--danger);
      }

      /* Form Panel
         The panel is a self-contained scroll region rather than a flex-shrink:0
         block: :host and .page-content both clip, so a form taller than the
         viewport (OKF/repository types with the project picker expanded) used to
         be unreachable — no scrollbar anywhere. flex:0 1 auto + min-height:0 lets
         the panel take only the space left over and hand the overflow to
         .form-body, keeping the title and the Test/Cancel/Create bar pinned. */
      .form-panel {
        margin: 0 var(--ds-gutter) 1rem;
        border: 1px solid var(--border-color, var(--surface-1));
        border-radius: var(--radius-surface);
        background: var(--panel-bg);
        display: flex;
        flex-direction: column;
        flex: 0 1 auto;
        min-height: 0;
        /* A form reads badly at the full width of a wide window. */
        width: min(100% - 2 * var(--ds-gutter), 860px);
      }

      .form-header {
        display: flex;
        align-items: center;
        justify-content: space-between;
        padding: 12px 16px;
        border-bottom: 1px solid var(--border-color, var(--surface-0));
        font-weight: 600;
        font-size: 15px;
        color: var(--text-primary, var(--text-primary));
        flex-shrink: 0;
      }

      /* The fields stood edge to edge; a column with one gap spaces every
         field and row alike. */
      .form-body {
        display: flex;
        flex-direction: column;
        gap: 14px;
        padding: 16px;
        overflow-y: auto;
        min-height: 0;
      }

      /* The column scrolls; nothing in it gives up height. Without this a
         row that clips its overflow (.form-row) shrinks to nothing once the
         form is taller than the panel. */
      .form-body > * {
        flex-shrink: 0;
      }

      /* A note or a row of buttons that follows a field belongs to it: it
         keeps its own small distance instead of the gap between fields. */
      .form-body > .form-hint,
      .form-body > .credential-retain-hint,
      .form-body > .trust-notice,
      .form-body > .ssh-key-actions,
      .form-body > .cred-file-actions {
        margin-top: -8px;
      }

      .form-row {
        display: flex;
        gap: 12px;
        overflow: hidden;
      }

      .flex-1 {
        flex: 1;
      }

      app-input.mono,
      app-textarea.mono {
        font-family: 'JetBrains Mono', monospace;
      }

      .form-row > app-form-field:not(.flex-1) {
        min-width: 0;
        max-width: 160px;
      }

      /* Pinned action bar — stays visible while .form-body scrolls. */
      .form-footer-bar {
        flex-shrink: 0;
        padding: 10px 14px;
        border-top: 1px solid var(--border-color, var(--surface-0));
        border-radius: 0 0 var(--radius-surface) var(--radius-surface);
        background: var(--panel-header-bg);
      }

      .form-footer-bar .form-actions {
        justify-content: flex-end;
      }

      .hint-inline {
        font-weight: 400;
        color: var(--text-muted);
        font-size: 11px;
      }

      .form-hint {
        margin-top: 6px;
        padding: 8px 10px;
        background: var(--info-tint);
        border: 1px solid var(--info-tint);
        border-radius: var(--radius-tag);
        font-size: 11px;
        color: var(--text-secondary, var(--text-secondary));
        line-height: 1.5;
      }

      .credential-retain-hint {
        margin-top: 4px;
        font-size: 11px;
        color: var(--text-muted);
      }

      /* Env var editor */
      .env-vars-editor {
        display: flex;
        flex-direction: column;
        gap: 6px;
      }

      .env-var-row {
        display: flex;
        align-items: center;
        gap: 6px;
      }

      app-input.env-key {
        flex: 0 0 200px;
      }

      app-input.env-key ::ng-deep input {
        text-transform: uppercase;
      }

      .env-eq {
        color: var(--text-muted);
        font-family: 'JetBrains Mono', monospace;
        font-size: 12px;
      }

      app-input.env-val {
        flex: 1;
      }

      .btn-add-env {
        align-self: flex-start;
      }

      .toggle-label {
        display: flex;
        align-items: center;
        gap: 6px;
        font-size: 12px;
        color: var(--text-primary, var(--text-primary));
        cursor: pointer;
      }

      .form-actions {
        display: flex;
        gap: 8px;
        align-items: center;
      }

      /* SSH key generation */
      .ssh-key-actions {
        display: flex;
        align-items: center;
        gap: 8px;
        margin-top: 6px;
        flex-wrap: wrap;
      }

      .ssh-key-actions .confirm-text {
        font-size: 12px;
        color: var(--warning, var(--text-primary));
      }

      /* Credential-file actions row (upload, generate) */
      .cred-file-actions {
        display: flex;
        align-items: center;
        gap: 8px;
        margin-top: 6px;
        flex-wrap: wrap;
      }

      /* Posture-1 trust notice — warning-tinted, slightly more prominent
         than .form-hint because it carries security-relevant copy. */
      .trust-notice {
        display: flex;
        align-items: flex-start;
        gap: 8px;
        margin-top: 8px;
        padding: 10px 12px;
        background: var(--warning-tint, var(--info-tint));
        border: 1px solid var(--warning-border, var(--info-tint));
        border-radius: var(--radius-tag);
        font-size: 12px;
        line-height: 1.5;
        color: var(--text-primary, var(--text-primary));
      }

      .trust-notice app-icon {
        flex-shrink: 0;
        margin-top: 1px;
        color: var(--warning, var(--text-primary));
      }

      /* Visibility (publish) section */
      .visibility-controls {
        display: flex;
        flex-direction: column;
        gap: 8px;
      }

      .visibility-toggle,
      .access-radio label {
        display: inline-flex;
        align-items: center;
        gap: 8px;
        cursor: pointer;
        font-size: 13px;
        color: var(--text-primary);
      }

      .access-radio {
        display: flex;
        gap: 20px;
      }

      /* Three choices with longer labels: they wrap on a narrow screen. */
      .server-questions-radio {
        flex-wrap: wrap;
        row-gap: 8px;
      }

      .generic-preview-toggle {
        display: flex;
        align-items: flex-start;
        gap: 8px;
        margin: 4px 0 8px;
        font-size: 12px;
        color: var(--text-secondary);
        cursor: pointer;
      }

      .generic-preview-toggle span {
        display: flex;
        flex-direction: column;
      }

      .generic-preview-toggle small {
        color: var(--text-muted);
      }

      .availability-section {
        display: flex;
        flex-direction: column;
        gap: 10px;
        margin: 12px 0;
        padding: 12px;
        border: 1px solid var(--border-color, var(--surface-1));
        border-radius: var(--radius-surface);
        background: var(--surface-0, transparent);
      }

      .availability-heading {
        font-size: 12px;
        font-weight: 600;
        text-transform: uppercase;
        letter-spacing: 0.06em;
        color: var(--text-muted);
      }

      .availability-option,
      .auto-attach-option {
        display: flex;
        align-items: flex-start;
        gap: 9px;
        cursor: pointer;
        color: var(--text-primary);
      }

      .availability-option span,
      .auto-attach-option span,
      .native-policy span {
        display: flex;
        flex-direction: column;
        gap: 2px;
      }

      .availability-option strong,
      .auto-attach-option strong {
        font-size: 13px;
        font-weight: 500;
      }

      .availability-option small,
      .auto-attach-option small,
      .native-policy small,
      .scope-count,
      .scope-empty,
      .project-option small {
        font-size: 11px;
        color: var(--text-muted);
      }

      .project-picker {
        display: flex;
        flex-direction: column;
        gap: 8px;
        margin-left: 24px;
      }

      .project-options {
        max-height: 180px;
        overflow: auto;
        display: flex;
        flex-direction: column;
        gap: 3px;
      }

      .project-option {
        display: flex;
        align-items: center;
        gap: 8px;
        padding: 6px 8px;
        border-radius: var(--radius-control);
        font-size: 12px;
        cursor: pointer;
      }

      .project-option:hover { background: var(--hover); }
      .project-option.retained-only { color: var(--warning); }
      .project-option small { margin-left: auto; }

      .selected-project-chips {
        display: flex;
        flex-wrap: wrap;
        gap: 5px;
      }

      .selected-project-chips app-chip app-icon {
        margin-left: 3px;
      }

      .native-policy {
        display: flex;
        align-items: flex-start;
        gap: 9px;
        padding: 8px 10px;
        border-radius: var(--radius-control);
        background: var(--info-tint);
        color: var(--text-primary);
        font-size: 13px;
      }

      .scope-load-state,
      .scope-error {
        display: flex;
        align-items: center;
        gap: 8px;
        padding: 8px 10px;
        font-size: 12px;
      }

      .scope-error {
        justify-content: space-between;
        color: var(--danger);
        background: var(--danger-tint);
        border-radius: var(--radius-control);
      }

      .impact-summary {
        margin-left: 24px;
        padding: 7px 9px;
        border-radius: var(--radius-control);
        background: var(--info-tint);
        color: var(--text-secondary);
        font-size: 11px;
      }

      /* Repeatable file editor for generic_file type */
      .generic-files-editor {
        display: flex;
        flex-direction: column;
        gap: 10px;
      }

      .generic-file-card {
        padding: 10px;
        border: 1px solid var(--border-color, var(--surface-0));
        border-radius: var(--radius-tag);
        background: var(--surface-1, transparent);
        display: flex;
        flex-direction: column;
        gap: 8px;
      }

      .generic-file-card-actions {
        display: flex;
        align-items: center;
        gap: 6px;
        align-self: flex-end;
      }

      .public-key-intro,
      .public-key-hint {
        margin: 0 0 10px;
        font-size: 13px;
        color: var(--text-primary, var(--text-primary));
      }

      .public-key-hint {
        margin-top: 10px;
        margin-bottom: 0;
        color: var(--text-muted);
      }

      .public-key-wrap {
        position: relative;
      }

      .public-key-block {
        font-family: 'JetBrains Mono', monospace;
        font-size: 12px;
        line-height: 1.4;
        padding: 10px 36px 10px 12px;
        margin: 0;
        background: var(--surface-1);
        border: 1px solid var(--border-color, var(--surface-1));
        border-radius: var(--radius-tag);
        white-space: pre-wrap;
        word-break: break-all;
      }

      .public-key-copy {
        position: absolute;
        top: 4px;
        right: 4px;
      }

      .test-result {
        display: flex;
        align-items: center;
        gap: 6px;
        padding: 8px 12px;
        margin-top: 8px;
        border-radius: var(--radius-control);
        font-size: 12px;
      }

      .test-ok {
        background: var(--success-tint);
        color: var(--success);
      }

      .test-error {
        background: var(--danger-tint);
        color: var(--danger);
      }

      .test-unsupported {
        background: var(--info-tint);
        color: var(--text-secondary);
      }

      /* Center States */
      .center-state {
        display: flex;
        flex-direction: column;
        align-items: center;
        justify-content: center;
        gap: 10px;
        padding: 40px;
        flex: 1;
        color: var(--text-muted);
        font-size: 13px;
        text-align: center;
      }

      .empty-title {
        font-size: 15px;
        font-weight: 600;
        color: var(--text-primary);
      }

      .empty-icon {
        font-size: 48px !important;
        opacity: 0.4;
      }

      .hint {
        max-width: 56ch;
        font-size: 13px;
        line-height: 1.45;
      }

      /* Table
         Padding lives on .table-inner, not here: .table-container is the flex
         item that gets squeezed to nothing when an open form claims the column,
         and padding on the item itself can't be squeezed — it would leave a 16px
         strip of clipped table header pinned to the bottom edge. Inside the
         scroll box it just gets clipped along with the rows. Same reason the
         load-more row sits inside rather than beside it. */
      .table-container {
        flex: 1;
        overflow: auto;
        min-height: 0;
      }

      /* Browsing: the page is the scroll box (see .ds-container), so the table
         keeps its natural height and only scrolls sideways when it must. */
      .ds-container:not(.form-open) .table-container {
        flex: none;
        overflow-x: auto;
        overflow-y: visible;
      }

      .table-inner {
        padding: 0 var(--ds-gutter) 1rem;
        container-type: inline-size;
      }

      /* The URL column goes first when the table is short of room: it is masked,
         truncated and empty for most connector types, and the form shows the
         full value. Same call the phone layout makes below. */
      @container (max-width: 1000px) {
        .col-url {
          display: none;
        }
      }

      .load-more-row {
        display: flex;
        justify-content: center;
        padding: 8px 12px 4px;
      }

      app-badge app-icon {
        margin-right: 4px;
      }

      /* Name cell: icon, then the name with its type beside it, then what the
         connector is for. The same anatomy as a row of a project's Connectors
         tab. */
      .name-cell {
        min-width: 260px;
      }

      .name-row {
        display: flex;
        align-items: flex-start;
        gap: 12px;
      }

      /* As tall as the icon at least, so a row with a name and nothing under
         it sits level with its icon rather than above it. */
      .name-text {
        display: flex;
        flex-direction: column;
        justify-content: center;
        flex: 1;
        min-width: 0;
        min-height: 32px;
      }

      .ds-icon {
        display: inline-flex;
        align-items: center;
        justify-content: center;
        width: 32px;
        height: 32px;
        flex-shrink: 0;
        border-radius: var(--radius-control);
        background: var(--surface-1);
        color: var(--text-secondary);
      }

      .ds-icon[data-type='kb'] { color: var(--accent-color); }
      .ds-icon[data-type='postgresql'],
      .ds-icon[data-type='repository'],
      .ds-icon[data-type='mcp'],
      .ds-icon[data-type^='cloud_'] { color: var(--info); }
      .ds-icon[data-type='neo4j'] { color: var(--success); }
      .ds-icon[data-type='email'],
      .ds-icon[data-type='webdav'] { color: var(--warning); }

      .ds-title {
        display: flex;
        align-items: baseline;
        flex-wrap: wrap;
        gap: 0 8px;
      }

      .ds-name {
        font-weight: 600;
        overflow-wrap: anywhere;
      }

      .ds-tool-name {
        font-family: var(--font-mono, monospace);
        font-size: 12px;
        color: var(--text-muted);
        white-space: nowrap;
      }

      .ds-type {
        font-size: 12px;
        color: var(--text-muted);
        white-space: nowrap;
      }

      .ds-desc {
        display: -webkit-box;
        -webkit-box-orient: vertical;
        -webkit-line-clamp: 2;
        line-clamp: 2;
        overflow: hidden;
        margin-top: 2px;
        max-width: 72ch;
        font-size: 12px;
        line-height: 1.45;
        color: var(--text-muted);
      }

      /* contain: the row fills the name cell but never sets its width. Its
         nowrap status text would otherwise claim 360px of table width. */
      .index-status-row {
        display: flex;
        align-items: center;
        gap: 6px;
        margin-top: 5px;
        max-width: 360px;
        contain: inline-size;
      }

      .index-status-detail,
      .index-status-error {
        min-width: 0;
        overflow: hidden;
        text-overflow: ellipsis;
        white-space: nowrap;
        font-size: 11px;
      }

      .index-status-detail {
        color: var(--text-muted);
      }

      .index-status-error {
        color: var(--danger);
      }

      /* The notes the last run skipped: six lines at most, the whole text on
         hover. Six hold both sentences when a run skips notes of both kinds;
         the line is there only when something was skipped. */
      .index-status-advisory {
        max-width: 360px;
        margin-top: 3px;
        font-size: 11px;
        color: var(--warning, var(--text-secondary));
        display: -webkit-box;
        -webkit-line-clamp: 6;
        -webkit-box-orient: vertical;
        overflow: hidden;
        overflow-wrap: anywhere;
      }

      .index-progress {
        display: inline-flex;
        align-items: center;
        gap: 6px;
        font-size: 10px;
        color: var(--text-muted);
      }

      .index-progress-count {
        font-variant-numeric: tabular-nums;
        white-space: nowrap;
      }

      .index-progress-track {
        position: relative;
        width: 64px;
        height: 4px;
        border-radius: var(--radius-tag);
        background: var(--surface-2);
        overflow: hidden;
      }

      .index-progress-fill {
        position: absolute;
        inset: 0 auto 0 0;
        height: 100%;
        border-radius: var(--radius-tag);
        background: var(--info, #3b82f6);
        transition: width 0.3s ease;
      }

      /* URL cell */
      .url-cell {
        font-family: 'JetBrains Mono', monospace;
        font-size: 11px;
        color: var(--text-secondary, var(--text-secondary));
        max-width: 220px;
        white-space: nowrap;
        overflow: hidden;
        text-overflow: ellipsis;
      }

      .mono {
        font-family: 'JetBrains Mono', monospace;
      }

      /* Action Buttons */
      .actions-cell {
        white-space: nowrap;
        text-align: right;
      }

      .actions-cell app-icon-button,
      .actions-cell .inline-test {
        vertical-align: middle;
      }

      .actions-cell app-icon-button + app-icon-button {
        margin-left: 2px;
      }

      .inline-test {
        margin-left: 4px;
      }

      .managed-note {
        display: inline-flex;
        align-items: center;
        margin-left: 6px;
        color: var(--text-muted);
        vertical-align: middle;
        cursor: help;
      }

      .inline-test.test-ok { color: var(--success); }
      .inline-test.test-error { color: var(--danger); }
      .inline-test.test-unsupported { color: var(--text-muted); }

      /* ===== Mobile (≤768px) =====
         The toolbar wraps onto two rows and the table shrinks to the name and a
         kebab, so nothing scrolls sideways (the row actions collapse into a ⋯
         overflow menu in the template). 768px matches ViewportService.isMobile(). */
      @media (max-width: 768px) {
        :host {
          --ds-gutter: 12px;
        }

        .catalog-filter-bar {
          grid-template-columns: 1fr 1fr;
        }

        .form-panel {
          width: auto;
        }

        /* Drop the low-value (masked + truncated) URL column, and the Visibility
           and Availability columns (both fold into the name cell as badges
           below), so the name and the kebab fit without horizontal scroll. */
        .col-url,
        .col-scope,
        .col-availability {
          display: none;
        }

        /* Fixed layout: the name takes what the 48px kebab column leaves. */
        .ds-table {
          table-layout: fixed;
        }

        .name-cell {
          min-width: 0;
        }

        .ds-table thead th:last-child,
        .ds-table td:last-child {
          width: 48px;
          padding-inline: 4px;
        }

        /* The kebab is the whole 48px actions column. A managed row's menu
           simply has no edit or delete entry. */
        .managed-note {
          display: none;
        }

        /* Scope shown under the name on mobile (its own column is hidden). */
        .ds-scope-row {
          display: flex;
          flex-wrap: wrap;
          gap: 4px;
          margin-top: 4px;
        }

        /* Env-var editor: let the key shrink so the value field isn't squeezed
           to ~68px next to the fixed 200px key. */
        app-input.env-key {
          flex: 1 1 0;
          min-width: 0;
        }

        /* Generic-file card rows wrap so the Upload / remove actions drop to their
           own line instead of crushing the Env-var field. */
        .generic-file-card .form-row {
          flex-wrap: wrap;
        }
      }
    `,
  ],
})
export class DatasourceListComponent implements OnInit {
  private readonly api = inject(ApiService);
  private readonly transloco = inject(TranslocoService);
  private readonly projectNameOf = injectProjectName();
  private readonly userService = inject(UserService);
  /** The installation default for MCP server questions, read for an admin
   *  (the endpoint is admin-only) to name it on "Follow the default". */
  private readonly adminSettings = inject(AdminUsersService);
  private serverQuestionsDefaultRequested = false;
  private readonly route = inject(ActivatedRoute, {optional: true});
  protected readonly viewport = inject(ViewportService);
  protected readonly capabilities = inject(CapabilitiesService);
  private readonly destroyRef = inject(DestroyRef);
  private readonly connectorDrivers = inject(ConnectorDriversService);
  /** Poll cadence for a KB that is still indexing. */
  private readonly INDEX_POLL_MS = 5000;

  // -- Driver specs (connector_drivers.md, D2) ------------------------------
  // The capability matrix decides which access levels the form offers and
  // whether the type has a bespoke section; until it loads, the form keeps
  // its pre-matrix behaviour.

  /** `ng serve` builds offer a built-in through the generic form. */
  protected readonly devMode = isDevMode();
  readonly genericFormPreview = signal(false);
  /** The generic form's latest config, credentials and connection URL. */
  readonly genericFormValue = signal<GenericFormValue | null>(null);
  /** The API's refusal, shown inside the generic form at the field it names. */
  readonly genericFormError = signal<ConnectorFormError | null>(null);
  /** What the generic form prefills on an edit; set once per open. */
  genericFormExisting: ExistingConnector | null = null;

  /** The managed MCP servers the matrix installs, offered as types of their
   *  own: none has a bespoke section, so the generic form renders its spec
   *  (its config's `access` choice is the driver's own levels). */
  readonly managedDrivers = computed(() => managedConnectorDrivers(this.connectorDrivers.drivers()));
  readonly liveDrivers = computed(() => liveConnectorDrivers(this.connectorDrivers.drivers()));

  /** The installed driver behind the form's type; null until the matrix loads. */
  formDriver(): ConnectorDriver | null {
    return this.connectorDrivers.forType(this.formData.type);
  }

  formAccess(): OfferedAccess | null {
    return offeredAccess(this.formDriver());
  }

  offersReadOnly(): boolean {
    const access = this.formAccess();
    return access ? access.readOnly !== null : true;
  }

  offersReadWrite(): boolean {
    const access = this.formAccess();
    // Before the matrix loads: the one rule the form always had.
    return access ? access.readWrite !== null : this.formData.type !== 'kb';
  }

  /** Whether the form shows the creator's read-only tag: for every type
   *  whose driver offers a level, but email, whose tier choice is its own,
   *  and a project's native KB, which its agents write with kb_write. */
  showsAccessChoice(): boolean {
    if (this.formData.type === 'email' || this.isNativeProjectConnector()) return false;
    return this.offersReadOnly() || this.offersReadWrite();
  }

  /** The creator's read-only tag as the form shows it: the user's choice
   *  when the driver offers both levels, else the only one it offers. Never
   *  chosen, a public connector is read-only and a private one is not, as
   *  the server reads it (decision 32). It decides the tools of everyone
   *  who uses the connector, together with a project link's read-only. */
  formReadOnly(): boolean {
    if (!this.offersReadWrite()) return true;
    if (!this.offersReadOnly()) return false;
    return this.formData.read_only ?? this.formData.is_global;
  }

  /** The `read_only` a save sends: a public connector's always (the
   *  publish confirmation weighs it), a private one's only once chosen, so
   *  a connector never touched keeps the server's default. */
  savedReadOnly(): boolean | undefined {
    if (this.formData.is_global) return this.formReadOnly();
    if (!this.showsAccessChoice() || this.formData.read_only === null) return undefined;
    return this.formReadOnly();
  }

  /** The hint under the tag. It says what SRW does, that it applies to
   *  everyone who uses the connector, and that the credential decides what
   *  is really allowed; it never promises that writes are impossible. */
  accessHintKey(): string {
    if (!this.offersReadWrite()) return 'datasources.form.accessKbHint';
    if (!this.offersReadOnly()) return 'datasources.form.accessReadWriteOnlyHint';
    if (this.isGithubAppForm()) return 'datasources.form.accessGithubAppHint';
    // No write tools to remove (env, file, key and kubeconfig delivery): the
    // tag only tells the agent.
    const writeTools = this.formAccess()?.readWrite?.tools;
    return Array.isArray(writeTools) && writeTools.length === 0
      ? 'datasources.form.accessAdvisoryHint'
      : 'datasources.form.accessReadOnlyHint';
  }

  /** Whether the form warns, under a SQL connector's connection URL, that
   *  read-only is a help and not a guarantee: the SQL tools refuse
   *  statements that write, but the database login decides what the server
   *  allows (a superuser can still read server files through functions).
   *  Shown at either access level, since the login is chosen here. */
  showsSqlLoginNotice(): boolean {
    return this.formData.type === 'postgresql';
  }

  /** Whether the form edits a GitHub App repository connector that keeps
   *  its App (C5, set up through the API): its read-only is enforced, by
   *  the contents: read token SRW mints for each execution. */
  isGithubAppForm(): boolean {
    if (this.formData.type !== 'repository' || this.editingId() === null) return false;
    return 'github_app' in this.unrenderedRepositoryConfig();
  }

  /** Whether a listed public connector reads as read-write. */
  isPublicReadWrite(ds: Datasource): boolean {
    return publicReadWrite(ds, this.connectorDrivers.forType(ds.type));
  }

  /** Whether a listed private connector carries its creator's read-only
   *  tag, so its owner sees what every user's agents get. Not for a driver
   *  with one read-write level, which binds every tool whatever the flag. */
  isPrivateReadOnly(ds: Datasource): boolean {
    return !ds.is_global && ds.read_only === true && !this.isPublicReadWrite(ds);
  }

  hasBespokeForm(): boolean {
    return bespokeFormFor(this.formDriver()?.name) !== null;
  }

  /** The generic form replaces the bespoke sections for a driver without
   *  one, or for any built-in under the development preview. */
  useGenericForm(): boolean {
    const driver = this.formDriver();
    if (!driver) return false;
    return !this.hasBespokeForm() || (this.devMode && this.genericFormPreview());
  }

  setGenericFormPreview(on: boolean): void {
    this.genericFormPreview.set(on);
    this.genericFormValue.set(null);
    this.genericFormError.set(null);
  }

  // State signals
  readonly datasources = signal<Datasource[]>([]);
  readonly isLoading = signal(false);
  /** Whether the connectors SRW keeps (a project's folders and knowledge
   *  base, a person's own cloud) are listed, below the user's own. Off by
   *  default: on an installation with a few projects they outnumber the
   *  user's own many times over. */
  readonly showKept = signal(false);
  /** The kept connectors, a list of their own with its own paging. */
  readonly keptDatasources = signal<Datasource[]>([]);
  readonly keptNextCursor = signal<string | null>(null);
  readonly keptLoading = signal(false);
  readonly keptLoadingMore = signal(false);
  private keptRequestSerial = 0;
  /** How many connectors of each type there are, under every filter but
   *  the type: the server's first-page counts, per list. */
  readonly ownTypeCounts = signal<Record<string, number>>({});
  readonly keptTypeCounts = signal<Record<string, number>>({});
  /** Whether the less used filters (project, availability, default,
   *  ownership, visibility) are shown. */
  readonly filtersOpen = signal(false);
  readonly typeFilter = signal<string>('all');
  readonly catalogSearch = signal('');
  readonly scopeFilter = signal<'all' | 'scope-all' | 'projects' | 'unavailable'>('all');
  readonly automaticFilter = signal<'all' | 'automatic' | 'manual'>('all');
  readonly ownershipFilter = signal<'all' | 'mine' | 'shared'>('all');
  readonly visibilityFilter = signal<'all' | 'private' | 'public'>('all');
  readonly catalogProjectId = signal('');
  readonly catalogProjectSearch = signal('');
  readonly catalogProjects = signal<LinkableDatasourceProject[]>([]);
  readonly catalogProjectsLoading = signal(false);
  readonly catalogProjectsError = signal(false);
  readonly catalogProjectsNextCursor = signal<string | null>(null);
  readonly catalogNextCursor = signal<string | null>(null);
  readonly isLoadingMore = signal(false);
  private catalogRequestSerial = 0;
  private catalogSearchTimer: ReturnType<typeof setTimeout> | null = null;
  private catalogProjectSearchTimer: ReturnType<typeof setTimeout> | null = null;
  private catalogProjectsRequestSerial = 0;
  readonly showForm = signal(false);
  readonly editingId = signal<string | null>(null);
  /** Original datasource in edit mode — publishConfirmTier compares against it. */
  private editingOriginal: Datasource | null = null;
  readonly showPublishConfirm = signal(false);
  /** Name to type in the confirm dialog; null = warn tier (no input). */
  readonly publishConfirmName = signal<string | null>(null);
  readonly testResults = signal<Record<string, DatasourceTestResult>>({});
  readonly testingIds = signal<Set<string>>(new Set());
  readonly indexStatuses = signal<Record<string, DatasourceIndexStatus>>({});
  readonly reindexingIds = signal<Set<string>>(new Set());
  readonly isTesting = signal(false);
  readonly isSaving = signal(false);
  readonly formTestResult = signal<DatasourceTestResult | null>(null);

  /** A type without a test is neither a pass nor a failure. */
  testResultIcon(result: DatasourceTestResult): string {
    if (result.status === 'ok') return 'check_circle';
    if (result.status === 'unsupported') return 'info';
    return 'error';
  }
  readonly successMessage = signal<string | null>(null);
  readonly errorMessage = signal<string | null>(null);

  // Shared availability-policy form state.
  readonly scopeTargets = signal<LinkableDatasourceProject[]>([]);
  readonly scopeTargetsLoading = signal(false);
  readonly scopeTargetsError = signal(false);
  readonly scopeTargetsNextCursor = signal<string | null>(null);
  readonly projectSearch = signal('');
  readonly formProjectIds = signal<Set<string>>(new Set());
  readonly selectedScopeTargets = computed<LinkableDatasourceProject[]>(() => {
    const targets = new Map(this.scopeTargets().map(project => [project.id, project]));
    return [...this.formProjectIds()]
      .map(id => targets.get(id) ?? {
        id,
        // A selected link can fall outside the current search/page. Its UUID
        // is still an authorized management value returned by the catalog and
        // remains removable without silently dropping it from the full set.
        name: id,
        user_role: null,
        addable: false,
        retained_only: true,
        linked: true,
      })
      .sort((left, right) => left.name.localeCompare(right.name));
  });
  private scopeTargetsRequestSerial = 0;
  private contextScopeTargetRequestSerial = 0;
  private projectSearchTimer: ReturnType<typeof setTimeout> | null = null;
  private scopeSelectionInitialized = false;

  // SSH key generation state
  readonly isGeneratingKey = signal(false);
  readonly showGenerateConfirm = signal(false);
  readonly showPublicKeyDialog = signal(false);
  readonly generatedPublicKey = signal<string>('');
  readonly publicKeyCopied = signal(false);
  private copiedResetTimer: ReturnType<typeof setTimeout> | null = null;

  // Filter options
  readonly typeFilters = [
    { labelKey: 'datasources.filter.all', value: 'all' },
    { labelKey: 'datasources.filter.credentials', value: 'credentials' },
    { labelKey: 'datasources.filter.generic', value: 'generic' },
    { labelKey: 'datasources.filter.repository', value: 'repository' },
    { labelKey: 'datasources.filter.kb', value: 'kb' },
    { labelKey: 'datasources.filter.postgresql', value: 'postgresql' },
    { labelKey: 'datasources.filter.neo4j', value: 'neo4j' },
    { labelKey: 'datasources.filter.mongodb', value: 'mongodb' },
    { labelKey: 'datasources.filter.webdav', value: 'webdav' },
    { labelKey: 'datasources.filter.email', value: 'email' },
    { labelKey: 'datasources.filter.mcp', value: 'mcp' },
    { labelKey: 'datasources.filter.kubeconfig', value: 'kubeconfig' },
    { labelKey: 'datasources.filter.ssh_key', value: 'ssh_key' },
    { labelKey: 'datasources.filter.generic_file', value: 'generic_file' },
  ];

  // Types whose credentials are materialized as files on the agent (rather
  // than env vars or live connections). No connection URL, no test button.
  readonly credentialFileTypes: DatasourceType[] = ['kubeconfig', 'ssh_key', 'generic_file'];

  isEnvType(): boolean {
    return this.formData.type === 'generic' || this.formData.type === 'credentials';
  }

  isCredentialFileType(type: DatasourceType | string = this.formData.type): boolean {
    return this.credentialFileTypes.includes(type as DatasourceType);
  }

  /** True for types that connect to something with a URL (everything except
   *  credential-files and email, whose endpoints live in credentials.imap/smtp). */
  hasConnectionUrl(): boolean {
    return !this.isCredentialFileType() && this.formData.type !== 'email';
  }

  isGitBackedType(type: DatasourceType | string = this.formData.type): boolean {
    return type === 'repository' || type === 'kb';
  }

  /** Which token-permission disclaimer applies, if any.

   *  A PAT with too few permissions fails at first use — inside an agent run,
   *  as a forge error nobody is watching for — so the form says up front what
   *  to grant. Empty when no token is being collected (SSH auth, or a type
   *  that has no repository behind it). */
  patScopeHintKey(): string {
    if (!this.isGitBackedType() || this.gitAuthMethod !== 'token') return '';
    return this.formData.type === 'kb'
      ? 'datasources.form.patScopesKb'
      : 'datasources.form.patScopesRepo';
  }

  /** A redacted REST URL represents an existing usable secret-bearing URL,
   * even when the sanitized display value is empty. */
  private hasConnectionUrlForSave(): boolean {
    return !!this.formData.connection_url.trim() || !!(
      this.editingId() && this.editingOriginal?.connection_url_redacted &&
      !this.connectionUrlDirty
    );
  }

  // Computed filtered list
  readonly filteredDatasources = computed(() => {
    const filter = this.typeFilter();
    // The server sends the user's own (managed=false); the same split here
    // covers the unpaged legacy list and an orchestrator that predates it.
    const own = this.datasources().filter((ds) => !isPlatformOwned(ds));
    if (filter === 'all') return own;
    return own.filter((ds) => ds.type === filter);
  });

  /** The kept connectors under the type filter (the server applies the
   *  others; the legacy list has none). */
  readonly keptRows = computed(() => {
    const filter = this.typeFilter();
    const kept = this.keptDatasources().filter((ds) => isPlatformOwned(ds));
    return filter === 'all' ? kept : kept.filter((ds) => ds.type === filter);
  });

  /** The kept connectors in groups: one per project, named after it, then
   *  the user's own and (for an administrator) other people's. Groups keep
   *  the order they first appear in (newest first), rows a fixed order. */
  readonly keptGroups = computed<KeptGroup[]>(() => {
    const me = this.userService.currentUser()?.id ?? null;
    const groups = new Map<string, KeptGroup>();
    for (const ds of this.keptRows()) {
      const owner = platformConnectorOwner(ds);
      const ownerId = platformConnectorOwnerId(ds);
      let group: Omit<KeptGroup, 'rows'>;
      if (owner === 'project' && ownerId) {
        group = {
          key: `project:${ownerId}`,
          projectId: ownerId,
          label: ds.native_project_name?.trim() || '',
          labelKey: 'datasources.kept.unnamedProject',
        };
      } else if (owner === 'user' && ownerId === me) {
        group = {key: 'yours', projectId: null, label: '', labelKey: 'datasources.kept.yours'};
      } else {
        group = {key: 'others', projectId: null, label: '', labelKey: 'datasources.kept.others'};
      }
      const existing = groups.get(group.key);
      if (existing) existing.rows.push(ds);
      else groups.set(group.key, {...group, rows: [ds]});
    }
    for (const group of groups.values()) {
      group.rows.sort((a, b) => keptKindRank(a) - keptKindRank(b));
      // A project the catalog sent no name for: say "Project" and its id.
      if (group.projectId && !group.label) {
        group.label = this.transloco.translate(group.labelKey, {id: group.projectId.slice(0, 8)});
      }
    }
    return [...groups.values()];
  });

  /** Columns a group heading spans: the ones on screen. A phone shows the
   *  name and the menu only; spanning hidden columns too would leave the
   *  fixed table layout room for columns nobody sees, squeezing the name. */
  readonly columnCount = computed(() => {
    if (this.viewport.isMobile()) return 2;
    return this.capabilities.datasourceScopeAutoAttachAvailable() ? 5 : 4;
  });

  /** How many connectors of each type the lists hold, under every filter but
   *  the type. The legacy list counts what it loaded. */
  readonly typeCounts = computed<Record<string, number>>(() => {
    if (!this.capabilities.datasourceScopeAutoAttachAvailable()) {
      const rows = this.datasources().filter((ds) => !isPlatformOwned(ds));
      if (this.showKept()) rows.push(...this.keptDatasources().filter((ds) => isPlatformOwned(ds)));
      return countTypes(rows);
    }
    const counts: Record<string, number> = {};
    addCounts(counts, this.ownTypeCounts());
    if (this.showKept()) addCounts(counts, this.keptTypeCounts());
    return counts;
  });

  /** The type strip: all, then each type there are connectors of, and the
   *  selected one even at none (so it can be cleared). */
  readonly typeChips = computed<ConnectorTypeChip[]>(() => {
    const counts = this.typeCounts();
    const selected = this.typeFilter();
    const types = new Set(Object.keys(counts).filter((type) => counts[type] > 0));
    if (selected !== 'all') types.add(selected);
    const rank = (type: string) => {
      const at = TYPE_ORDER.indexOf(type);
      return at < 0 ? TYPE_ORDER.length : at;
    };
    const ordered = [...types].sort((a, b) => rank(a) - rank(b) || a.localeCompare(b));
    const total = Object.values(counts).reduce((sum, n) => sum + n, 0);
    return [
      {value: 'all', count: total},
      ...ordered.map((type) => ({value: type, count: counts[type] ?? 0})),
    ];
  });

  /** A removable token for every applied filter but the type (the strip
   *  shows that one), including the default one that hides what SRW keeps. */
  readonly filterTokens = computed<ConnectorFilterToken[]>(() => {
    const t = (key: string) => this.transloco.translate(key);
    const tokens: ConnectorFilterToken[] = [];
    const search = this.catalogSearch().trim();
    if (search) {
      tokens.push({id: 'search', labelKey: 'datasources.catalog.token.search', labelParams: {term: search}});
    }
    const projectId = this.catalogProjectId();
    if (projectId) {
      const name = this.projectNameOf(this.catalogProjects().find((project) => project.id === projectId)?.name, projectId) ?? projectId.slice(0, 8);
      tokens.push({id: 'project', labelKey: 'datasources.catalog.token.project', labelParams: {name}});
    }
    const availability = {
      'scope-all': 'datasources.catalog.everywhere',
      projects: 'datasources.catalog.projectScoped',
      unavailable: 'datasources.catalog.unavailable',
    }[this.scopeFilter() as string];
    if (availability) {
      tokens.push({
        id: 'availability',
        labelKey: 'datasources.catalog.token.availability',
        labelParams: {value: t(availability)},
      });
    }
    if (this.automaticFilter() !== 'all') {
      tokens.push({id: 'automatic', labelKey: `datasources.catalog.token.${this.automaticFilter()}`});
    }
    if (this.ownershipFilter() !== 'all') {
      tokens.push({id: 'ownership', labelKey: `datasources.catalog.token.${this.ownershipFilter()}`});
    }
    if (this.visibilityFilter() !== 'all') {
      tokens.push({id: 'visibility', labelKey: `datasources.catalog.token.${this.visibilityFilter()}`});
    }
    if (!this.showKept()) {
      tokens.push({id: 'kept', labelKey: 'datasources.catalog.token.keptHidden'});
    }
    return tokens;
  });

  /** Why the user's own list is empty: something narrows it, or they have
   *  made no connector yet. */
  readonly emptyKind = computed<'filtered' | 'none'>(() =>
    this.catalogSearch().trim() ||
    this.typeFilter() !== 'all' ||
    this.catalogProjectId() !== '' ||
    this.scopeFilter() !== 'all' ||
    this.automaticFilter() !== 'all' ||
    this.ownershipFilter() !== 'all' ||
    this.visibilityFilter() !== 'all'
      ? 'filtered'
      : 'none',
  );

  // URL placeholder based on type
  readonly urlPlaceholder = computed(() => {
    const placeholders: Record<string, string> = {
      generic: 'e.g. postgresql://host:5432/db or https://api.example.com',
      repository: 'https://github.com/org/repo.git',
      kb: 'https://github.com/org/knowledge-base.git',
      postgresql: 'postgres://user:pass@host:5432/dbname',
      neo4j: 'bolt://host:7687',
      mongodb: 'mongodb://user:pass@host:27017/dbname',
      webdav: 'http://host:8800/remote.php/dav/files/user/',
      mcp: 'https://mcp.example.com/mcp',
    };
    return placeholders[this.formData.type] || '';
  });

  // Credential-file form state. Reused for editing too: when the user opens
  // an edit form, the contents stay blank (credentials never come back from
  // the API), so the user re-pastes if they want to replace the stored value.
  kubeconfigContent = '';
  genericFiles: Array<{
    name: string;
    target_path: string;
    contents: string;
    mode: string;
    env_var: string;
  }> = [];

  /** The name the agent sees breaks the server's rule (schemas/datasources
   *  TOOL_NAME_PATTERN): lower case, a letter first, single - or _ between
   *  letters and digits, at most 16 characters. */
  toolNameInvalid(): boolean {
    const value = (this.formData.tool_name ?? '').trim();
    return value !== '' && (value.length > 16 || !TOOL_NAME_PATTERN.test(value));
  }

  /** Editing a connector SRW keeps: its names are SRW's. */
  editingKept(): boolean {
    return !!this.editingId() && !!this.editingOriginal && isPlatformOwned(this.editingOriginal);
  }

  // Whether the form can be saved (method, not computed, because formData is a plain object)
  canSave(): boolean {
    if (!this.formData.name) return false;
    if (this.toolNameInvalid()) return false;
    if (this.capabilities.datasourceScopeAutoAttachAvailable()) {
      if (this.scopeTargetsLoading() || this.scopeTargetsError()) return false;
      if (this.formData.scope_mode === null) return false;
      if (this.formData.scope_mode === 'projects' && this.formProjectIds().size === 0) {
        return false;
      }
    }
    // The generic form holds back an obviously incomplete submit (including
    // an edit that would wipe stored secrets); the driver's validate is the
    // authority on the rest, and its refusal shows at the field it names.
    if (this.useGenericForm()) return this.genericFormValue()?.problems.length === 0;
    if (this.formData.type === 'credentials') {
      return this.editingId() !== null || this.envVars.some(row => row.key.trim() && row.value);
    }
    if (this.formData.type === 'generic') {
      return !!(this.formData.description);
    }
    if (this.formData.type === 'kubeconfig') {
      // On edit, leaving contents blank means "keep existing".
      return this.editingId() !== null || !!this.kubeconfigContent.trim();
    }
    if (this.formData.type === 'ssh_key') {
      return this.editingId() !== null || !!this.gitSshKey.trim();
    }
    if (this.formData.type === 'generic_file') {
      if (this.editingId() !== null) return true;
      // At least one file with both target_path and contents.
      return this.genericFiles.some(
        (f) => f.target_path.trim() && f.contents.length > 0,
      );
    }
    if (this.formData.type === 'email') {
      if (this.emailHasWildcard() && !this.emailForm.allow_all_recipients) return false;
      const mail = this.emailForm;
      if (mail.provider === 'microsoft_graph') {
        return !!(mail.mailbox?.trim() && mail.tenant_id?.trim() && mail.client_id?.trim() &&
          (mail.auth !== 'secret' || (mail.secret.trim() && mail.expires_on)));
      }
      if (mail.savedGraph && !this.formCredentials.password) return false;
      // Editing without touching credentials means "keep existing" — the
      // stored imap/smtp endpoints live inside the (redacted) credentials.
      const wantsCredentialUpdate =
        !!this.formCredentials.username || !!this.formCredentials.password;
      if (this.editingId() !== null && !wantsCredentialUpdate) return true;
      return !!(
        this.formCredentials.username &&
        this.formCredentials.password &&
        this.emailForm.imap_host.trim() &&
        (this.emailForm.access !== 'send' || this.emailForm.smtp_host.trim())
      );
    }
    if (this.formData.type === 'mcp') {
      // Existing credentials are redacted by the API; an untouched edit keeps
      // the stored connection and remains testable.
      if (this.editingId() !== null && !this.mcpCredentialsWereEntered()) {
        return true;
      }
      return !!this.formData.connection_url.trim();
    }
    if (this.formData.type === 'kb' && this.isNativeProjectConnector()) {
      // The native project vault is not a remote repository and deliberately
      // has no connection URL. Its ordinary metadata/root-path fields remain
      // editable while the policy block stays project-managed.
      return true;
    }
    if (this.formData.type === 'repository') {
      // forge is required — self-hosted hosts don't default it, so an empty
      // selection must block save rather than let the server 400.
      return this.hasConnectionUrlForSave() && !!this.formData.forge;
    }
    return this.hasConnectionUrlForSave();
  }

  canTestFromForm(): boolean {
    // A public certificate has to be uploaded in Entra before it can be tested.
    if (this.formData.type === 'email' && this.emailForm.provider === 'microsoft_graph' && this.emailForm.auth === 'generate') return false;
    return this.canSave();
  }

  // Form data (mutable object, not a signal, matching job-create pattern)
  formData: {
    name: string;
    /** The name the agent sees; '' = the connector's name. */
    tool_name: string;
    type: DatasourceType;
    connection_url: string;
    description: string;
    cli_hint: string;
    default_branch: string;
    root_path: string;
    /** Repository only; '' means "not yet chosen" (blocks canSave()). */
    forge: RepositoryForge | '';
    mcpTransport: McpTransport;
    mcpToken: string;
    mcpHeaders: KeyValueRow[];
    /** MCP connectors: `config.server_questions`; 'inherit' stores none. */
    serverQuestions: 'inherit' | McpServerQuestionsChoice;
    is_global: boolean;
    /** The creator's read-only tag; null until chosen (see formReadOnly). */
    read_only: boolean | null;
    scope_mode: DatasourceScopeMode | null;
    auto_attach: boolean;
    policy_revision: number | null;
  } = {
    name: '',
    tool_name: '',
    type: 'generic',
    connection_url: '',
    description: '',
    cli_hint: '',
    default_branch: '',
    root_path: '',
    forge: '',
    mcpTransport: 'http',
    mcpToken: '',
    mcpHeaders: [],
    serverQuestions: 'inherit',
    is_global: false,
    read_only: null,
    scope_mode: null,
    auto_attach: false,
    policy_revision: null,
  };

  formCredentials: { username: string; password: string } = {
    username: '',
    password: '',
  };

  // Email (IMAP/SMTP) form state. Endpoints are credentials (redacted on
  // read-back, "leave blank to keep"); tier/scoping is non-secret config
  // and round-trips through ds.config on edit.
  mailExpiresSoon(): boolean {
    return Date.parse(this.emailForm.expires_on) < Date.now() + 30 * 86400000;
  }

  downloadMailCertificate(): void {
    const link = document.createElement('a');
    link.href = URL.createObjectURL(new Blob([this.emailForm.certificate], {type: 'application/x-pem-file'}));
    link.download = 'srw-mail.cer';
    link.click();
    setTimeout(() => URL.revokeObjectURL(link.href), 1000);
  }

  emailForm: {
    tenant_id: string;
    client_id: string;
    mailbox: string;
    auth: string;
    secret: string;
    expires_on: string;
    certificate: string;
    savedGraph: boolean;
    provider: string;
    imap_host: string;
    imap_port: string;
    imap_security: 'ssl' | 'starttls';
    smtp_host: string;
    smtp_port: string;
    smtp_security: 'ssl' | 'starttls';
    access: EmailAccessTier;
    folders: string;
    drafts_folder: string;
    from_address: string;
    tls_pins: NonNullable<DatasourceConfig['tls_pins']>;
    signature: string;
    send_limit: string;
    allow_all_recipients: boolean;
    recipient_allowlist: string;
    unattended_send: boolean;
  } = this.defaultEmailForm();

  /** Host/port/security presets for the app-password-capable providers
   *  (knowledge-base/knowledge/features/email_datasource.md "Provider reality"). */
  private readonly emailProviderPresets: Record<
    string,
    {
      imap_host: string;
      imap_port: string;
      imap_security: 'ssl' | 'starttls';
      smtp_host: string;
      smtp_port: string;
      smtp_security: 'ssl' | 'starttls';
    }
  > = {
    gmail: {
      imap_host: 'imap.gmail.com', imap_port: '993', imap_security: 'ssl',
      smtp_host: 'smtp.gmail.com', smtp_port: '587', smtp_security: 'starttls',
    },
    fastmail: {
      imap_host: 'imap.fastmail.com', imap_port: '993', imap_security: 'ssl',
      smtp_host: 'smtp.fastmail.com', smtp_port: '587', smtp_security: 'starttls',
    },
    icloud: {
      imap_host: 'imap.mail.me.com', imap_port: '993', imap_security: 'ssl',
      smtp_host: 'smtp.mail.me.com', smtp_port: '587', smtp_security: 'starttls',
    },
    yahoo: {
      imap_host: 'imap.mail.yahoo.com', imap_port: '993', imap_security: 'ssl',
      smtp_host: 'smtp.mail.yahoo.com', smtp_port: '465', smtp_security: 'ssl',
    },
    mailbox: {
      imap_host: 'imap.mailbox.org', imap_port: '993', imap_security: 'ssl',
      smtp_host: 'smtp.mailbox.org', smtp_port: '587', smtp_security: 'starttls',
    },
    gmx: {
      imap_host: 'imap.gmx.net', imap_port: '993', imap_security: 'ssl',
      smtp_host: 'mail.gmx.net', smtp_port: '465', smtp_security: 'ssl',
    },
  };

  private defaultEmailForm(): DatasourceListComponent['emailForm'] {
    return {
      provider: 'custom',
      tenant_id: '', client_id: '', mailbox: '', secret: '', certificate: '',
      expires_on: '', auth: 'generate', savedGraph: false,
      imap_host: '',
      imap_port: '993',
      imap_security: 'ssl',
      smtp_host: '',
      smtp_port: '587',
      smtp_security: 'starttls',
      access: 'draft',
      folders: '',
      drafts_folder: 'Drafts',
      from_address: '',
      tls_pins: {},
      signature: '',
      send_limit: '',
      allow_all_recipients: false,
      recipient_allowlist: '',
      unattended_send: false,
    };
  }

  emailHasWildcard(): boolean {
    return this.parseListInput(this.emailForm.recipient_allowlist).includes('*');
  }

  onEmailProviderSelect(value: string | null): void {
    this.emailForm.provider = value || 'custom';
    const preset = this.emailProviderPresets[this.emailForm.provider];
    if (preset) {
      this.emailForm.imap_host = preset.imap_host;
      this.emailForm.imap_port = preset.imap_port;
      this.emailForm.imap_security = preset.imap_security;
      this.emailForm.smtp_host = preset.smtp_host;
      this.emailForm.smtp_port = preset.smtp_port;
      this.emailForm.smtp_security = preset.smtp_security;
    }
  }

  onEmailAccessChange(value: string | null): void {
    if (value === 'read' || value === 'read_write' || value === 'draft' || value === 'send') {
      this.emailForm.access = value;
    }
  }

  onEmailSecurityChange(which: 'imap' | 'smtp', value: string | null): void {
    const security = value === 'starttls' ? 'starttls' : 'ssl';
    if (which === 'imap') this.emailForm.imap_security = security;
    else this.emailForm.smtp_security = security;
  }

  /** One-line description for the currently selected access tier. */
  emailAccessHintKey(): string {
    const suffixes: Record<EmailAccessTier, string> = {
      read: 'emailAccessHintRead',
      read_write: 'emailAccessHintReadWrite',
      draft: 'emailAccessHintDraft',
      send: 'emailAccessHintSend',
    };
    return `datasources.form.${suffixes[this.emailForm.access]}`;
  }

  // Repository auth form state
  gitAuthMethod: 'token' | 'ssh' = 'token';
  gitSshKey = '';

  // SSH endpoint of an ssh_key connector, and the pinned host keys of it or
  // of an SSH-key repository. Non-secret config, so it round-trips on edit.
  sshHost = '';
  sshUser = '';
  sshPort = '';
  sshKnownHosts = '';
  /** A token repository's upstream CA (PEM) for SRW's git swap driver. */
  repoUpstreamCa = '';

  /** An SSH connector with an endpoint: Test reaches it and reports its key. */
  isSshEndpointForm(): boolean {
    return (
      (this.formData.type === 'repository' && this.gitAuthMethod === 'ssh') ||
      (this.formData.type === 'ssh_key' && !!this.sshHost.trim())
    );
  }

  /** Whether the form offers Test (SSH connectors report the host key). */
  formTestAvailable(): boolean {
    if (this.isSshEndpointForm()) return true;
    return (
      !this.isEnvType() &&
      this.formData.type !== 'repository' &&
      !this.isCredentialFileType()
    );
  }

  /** Whether the edited address is on another host while the credential is
   *  still blank: a saved one is not sent to a new address. A database whose
   *  login is part of its URL has none to enter, and a GitHub App's key is
   *  not this form's. */
  needsSecretAgain(): boolean {
    if (!this.editingId() || !this.editingOriginal || !this.connectionUrlDirty) return false;
    if (['postgresql', 'mongodb'].includes(this.formData.type) || this.isGithubAppForm()) return false;
    if (this.isGitBackedType() && this.gitAuthMethod === 'ssh') return false;
    return (
      pointsToAnotherHost(this.editingOriginal.connection_url, this.formData.connection_url) &&
      this.buildCredentials() === undefined
    );
  }

  /** What Test must reach while editing: the form as typed, unsaved. An
   *  SSH connector's endpoint; an MCP server's URL and credentials, so a
   *  token typed and not yet saved is the one sent. Blank fields keep the
   *  saved values, as they do on Save. */
  removeMailTrust(kind: string): void {
    delete this.emailForm.tls_pins[kind];
  }

  trustMailCertificate(): void {
    const details = this.formTestResult()?.details;
    if (details?.protocol && details.pin && this.formData.type === 'email') {
      this.emailForm.tls_pins[details.protocol] = details.pin;
      this.formTestResult.set(null);
    }
  }

  private formTestEdits(): DatasourceTestEdits | undefined {
    if (this.formData.type === 'email') {
      const credentials = this.buildCredentials();
      return {config: this.buildTypeConfig(), ...(credentials ? {credentials} : {})};
    }
    if (this.formData.type === 'mcp') {
      const edits: DatasourceTestEdits = {};
      const url = this.connectionUrlForPayload();
      if (url) edits.connection_url = url;
      const credentials = this.buildCredentials();
      if (credentials) edits.credentials = credentials;
      return Object.keys(edits).length > 0 ? edits : undefined;
    }
    if (!this.isSshEndpointForm()) return undefined;
    if (this.formData.type === 'repository') {
      return {connection_url: this.connectionUrlForPayload(), config: this.buildTypeConfig()};
    }
    return {config: this.buildTypeConfig()};
  }

  /** A host or port edit drops the pin: it named the old endpoint. */
  onSshEndpointChange(field: 'host' | 'port', value: string): void {
    const previous = field === 'host' ? this.sshHost : this.sshPort;
    if (field === 'host') this.sshHost = value;
    else this.sshPort = value;
    if (value.trim() !== previous.trim()) this.sshKnownHosts = '';
  }

  /** The host key a Test just reported, when this form can pin it. */
  testedHostKeyToPin(): string | null {
    const hostKey = this.formTestResult()?.details?.host_key;
    if (typeof hostKey !== 'string' || !hostKey) return null;
    if (!this.isSshEndpointForm() || this.sshKnownHosts.trim() === hostKey) return null;
    return hostKey;
  }

  /** Put the tested host key into the known_hosts field; Save persists it. */
  pinTestedHostKey(hostKey: string): void {
    this.sshKnownHosts = hostKey;
  }

  // Generic env var editor
  envVars: { key: string; value: string }[] = [];
  private mcpTransportDirty = false;
  /** True once the user has explicitly picked a forge via onForgeSelect in
   *  this form session. Mirrors mcpTransportDirty: stops onConnectionUrlChange
   *  from re-inferring over a deliberate choice, and is reset on open/close. */
  private forgeDirty = false;
  private connectionUrlDirty = false;

  ngOnInit(): void {
    // Capabilities are fetched asynchronously. Start in fail-closed legacy
    // mode, then reload from the v1 catalog once the deployment explicitly
    // confirms support. Replay makes an already-resolved capability use the
    // right source on the initial refresh without causing a duplicate call.
    let initialising = true;
    this.capabilities.datasourceScopeAutoAttachAvailability$
      .pipe(takeUntilDestroyed(this.destroyRef))
      .subscribe((available) => {
        if (!initialising) {
          this.refresh();
          if (available) this.loadCatalogProjects(true);
          else this.resetCatalogProjectFilter();
        }
      });
    initialising = false;
    this.connectorDrivers.load();
    this.refresh();
    if (this.capabilities.datasourceScopeAutoAttachAvailable()) {
      this.loadCatalogProjects(true);
    }
    // Live-refresh KB index status while any KB is still converging. The tick is
    // a cheap no-op when nothing is indexing; an HTTP GET only fires for rows
    // actually pending/indexing, and stops once they reach a terminal status
    // (ready/partial/failed).
    timer(this.INDEX_POLL_MS, this.INDEX_POLL_MS)
      .pipe(takeUntilDestroyed(this.destroyRef))
      .subscribe(() => this.pollActiveIndexStatuses());
  }

  refresh(): void {
    const serial = ++this.catalogRequestSerial;
    this.isLoading.set(true);
    this.indexStatuses.set({});
    if (!this.capabilities.datasourceScopeAutoAttachAvailable()) {
      // The legacy list is unpaged and unfiltered: it holds both lists, and
      // the type filter and its counts work on what it loaded.
      this.catalogNextCursor.set(null);
      this.keptNextCursor.set(null);
      this.isLoadingMore.set(false);
      this.api.getDatasources().subscribe({
        next: (rows) => {
          if (serial !== this.catalogRequestSerial) return;
          this.applyCatalogRows(rows.filter((ds) => !isPlatformOwned(ds)), false);
          this.applyKeptRows(rows.filter((ds) => isPlatformOwned(ds)), false);
          this.isLoading.set(false);
        },
        error: () => {
          if (serial !== this.catalogRequestSerial) return;
          this.isLoading.set(false);
          this.errorMessage.set(this.transloco.translate('datasources.catalog.loadFailed'));
        },
      });
      return;
    }
    this.api.getDatasourceCatalog(this.catalogFilters(false)).subscribe({
      next: (response) => {
        if (serial !== this.catalogRequestSerial) return;
        this.applyCatalogRows(response.items, false);
        this.catalogNextCursor.set(response.next_cursor);
        // An orchestrator that predates the counts: what this page holds.
        this.ownTypeCounts.set(response.type_counts ?? countTypes(response.items));
        this.isLoading.set(false);
      },
      error: () => {
        if (serial !== this.catalogRequestSerial) return;
        this.isLoading.set(false);
        this.errorMessage.set(this.transloco.translate('datasources.catalog.loadFailed'));
      },
    });
    if (this.showKept()) this.loadKept();
  }

  loadMoreCatalog(): void {
    if (!this.capabilities.datasourceScopeAutoAttachAvailable()) return;
    const cursor = this.catalogNextCursor();
    if (!cursor || this.isLoadingMore()) return;
    const serial = ++this.catalogRequestSerial;
    this.isLoadingMore.set(true);
    this.api.getDatasourceCatalog({...this.catalogFilters(false), cursor}).subscribe({
      next: (response) => {
        if (serial !== this.catalogRequestSerial) return;
        this.applyCatalogRows(response.items, true);
        this.catalogNextCursor.set(response.next_cursor);
        this.isLoadingMore.set(false);
      },
      error: () => {
        if (serial !== this.catalogRequestSerial) return;
        this.isLoadingMore.set(false);
        this.errorMessage.set(this.transloco.translate('datasources.catalog.loadMoreFailed'));
      },
    });
  }

  /** The first page of what SRW keeps, under the same filters. The legacy
   *  list loaded it with everything else. */
  private loadKept(): void {
    if (!this.capabilities.datasourceScopeAutoAttachAvailable()) return;
    const serial = ++this.keptRequestSerial;
    this.keptLoading.set(true);
    this.keptLoadingMore.set(false);
    this.api.getDatasourceCatalog(this.catalogFilters(true)).subscribe({
      next: (response) => {
        if (serial !== this.keptRequestSerial) return;
        this.applyKeptRows(response.items, false);
        this.keptNextCursor.set(response.next_cursor);
        this.keptTypeCounts.set(response.type_counts ?? countTypes(response.items));
        this.keptLoading.set(false);
      },
      error: () => {
        if (serial !== this.keptRequestSerial) return;
        this.keptLoading.set(false);
        this.errorMessage.set(this.transloco.translate('datasources.catalog.loadFailed'));
      },
    });
  }

  loadMoreKept(): void {
    if (!this.capabilities.datasourceScopeAutoAttachAvailable()) return;
    const cursor = this.keptNextCursor();
    if (!cursor || this.keptLoadingMore()) return;
    const serial = ++this.keptRequestSerial;
    this.keptLoadingMore.set(true);
    this.api.getDatasourceCatalog({...this.catalogFilters(true), cursor}).subscribe({
      next: (response) => {
        if (serial !== this.keptRequestSerial) return;
        this.applyKeptRows(response.items, true);
        this.keptNextCursor.set(response.next_cursor);
        this.keptLoadingMore.set(false);
      },
      error: () => {
        if (serial !== this.keptRequestSerial) return;
        this.keptLoadingMore.set(false);
        this.errorMessage.set(this.transloco.translate('datasources.catalog.loadMoreFailed'));
      },
    });
  }

  private catalogFilters(managed: boolean): DatasourceCatalogFilters {
    const filters: DatasourceCatalogFilters = {limit: 50};
    const q = this.catalogSearch().trim();
    if (q) filters.q = q;
    if (this.catalogProjectId()) filters.project_id = this.catalogProjectId();
    if (this.typeFilter() !== 'all') filters.type = this.typeFilter() as DatasourceType;
    if (this.scopeFilter() === 'scope-all') filters.availability = 'all';
    if (this.scopeFilter() === 'projects') filters.availability = 'projects';
    if (this.scopeFilter() === 'unavailable') filters.availability = 'unavailable';
    if (this.automaticFilter() !== 'all') {
      filters.auto_attach = this.automaticFilter() === 'automatic';
    }
    const ownership = this.ownershipFilter();
    if (ownership !== 'all') filters.ownership = ownership;
    const visibility = this.visibilityFilter();
    if (visibility !== 'all') filters.visibility = visibility;
    filters.managed = managed;
    return filters;
  }

  private applyCatalogRows(rows: Datasource[], append: boolean): void {
    const merged = append
      ? [...this.datasources(), ...rows.filter(row => !this.datasources().some(old => old.id === row.id))]
      : rows;
    this.datasources.set(merged);
    for (const ds of rows) {
      if (ds.type === 'kb') this.loadIndexStatus(ds.id);
    }
  }

  private applyKeptRows(rows: Datasource[], append: boolean): void {
    const current = this.keptDatasources();
    this.keptDatasources.set(
      append ? [...current, ...rows.filter((row) => !current.some((old) => old.id === row.id))] : rows,
    );
    for (const ds of rows) {
      if (ds.type === 'kb') this.loadIndexStatus(ds.id);
    }
  }

  onTypeFilter(value: string): void {
    if (value === this.typeFilter()) return;
    this.typeFilter.set(value);
    // The legacy list filters what it holds.
    if (this.capabilities.datasourceScopeAutoAttachAvailable()) this.refresh();
  }

  /** Show or hide what SRW keeps. Showing loads it; the user's own list is
   *  not touched either way. */
  setShowKept(show: boolean): void {
    if (show === this.showKept()) return;
    this.showKept.set(show);
    if (show) this.loadKept();
  }

  toggleFilters(): void {
    this.filtersOpen.update((open) => !open);
  }

  /** Remove one applied filter, the way its token says. */
  removeFilterToken(id: string): void {
    switch (id) {
      case 'kept':
        this.setShowKept(true);
        return;
      case 'search':
        if (this.catalogSearchTimer) clearTimeout(this.catalogSearchTimer);
        this.catalogSearch.set('');
        break;
      case 'project':
        this.catalogProjectId.set('');
        break;
      case 'availability':
        this.scopeFilter.set('all');
        break;
      case 'automatic':
        this.automaticFilter.set('all');
        break;
      case 'ownership':
        this.ownershipFilter.set('all');
        break;
      case 'visibility':
        this.visibilityFilter.set('all');
        break;
      default:
        return;
    }
    this.refresh();
  }

  /** Back to the defaults: no search, every type, no filter, and what SRW
   *  keeps hidden again (as the jobs list's "Clear all" hides archived
   *  projects again). One request, not one per filter. */
  clearFilters(): void {
    if (this.catalogSearchTimer) clearTimeout(this.catalogSearchTimer);
    this.catalogSearch.set('');
    this.typeFilter.set('all');
    this.catalogProjectId.set('');
    this.scopeFilter.set('all');
    this.automaticFilter.set('all');
    this.ownershipFilter.set('all');
    this.visibilityFilter.set('all');
    this.showKept.set(false);
    this.refresh();
  }

  /** What a row is, beside its name: what a connector SRW keeps is to its
   *  project or user ("Project folder"), else the connector type. */
  typeLabelKey(ds: Datasource): string {
    return platformKindLabelKey(ds) ?? 'datasources.filter.' + ds.type;
  }

  /** Whether a row has anything behind its menu: the two reindex actions of
   *  a knowledge base, and Delete where the row may be deleted. */
  hasRowMenu(ds: Datasource): boolean {
    return ds.type === 'kb' || this.canDeleteRow(ds);
  }

  onCatalogSearch(value: string): void {
    this.catalogSearch.set(value);
    if (this.catalogSearchTimer) clearTimeout(this.catalogSearchTimer);
    this.catalogSearchTimer = setTimeout(() => this.refresh(), 250);
  }

  onCatalogProjectFilter(value: string | null): void {
    this.catalogProjectId.set(value ?? '');
    this.refresh();
  }

  onCatalogProjectSearch(value: string): void {
    this.catalogProjectSearch.set(value);
    if (this.catalogProjectSearchTimer) clearTimeout(this.catalogProjectSearchTimer);
    this.catalogProjectSearchTimer = setTimeout(() => this.loadCatalogProjects(true), 250);
  }

  loadCatalogProjects(reset = true): void {
    if (!this.capabilities.datasourceScopeAutoAttachAvailable()) return;
    const cursor = reset ? null : this.catalogProjectsNextCursor();
    if (!reset && !cursor) return;
    const serial = ++this.catalogProjectsRequestSerial;
    this.catalogProjectsLoading.set(true);
    this.catalogProjectsError.set(false);
    this.api.getLinkableDatasourceProjects({
      q: this.catalogProjectSearch().trim() || undefined,
      cursor: cursor ?? undefined,
      limit: 50,
    }).subscribe({
      next: (response) => {
        if (serial !== this.catalogProjectsRequestSerial) return;
        const previous = reset ? [] : this.catalogProjects();
        const selected = this.catalogProjects().find(
          project => project.id === this.catalogProjectId(),
        );
        const incoming = response.items;
        this.catalogProjects.set([
          ...(selected && !incoming.some(project => project.id === selected.id)
            ? [selected]
            : []),
          ...previous.filter(
            project => !incoming.some(item => item.id === project.id) && project.id !== selected?.id,
          ),
          ...incoming,
        ]);
        this.catalogProjectsNextCursor.set(response.next_cursor);
        this.catalogProjectsLoading.set(false);
      },
      error: () => {
        if (serial !== this.catalogProjectsRequestSerial) return;
        this.catalogProjectsLoading.set(false);
        this.catalogProjectsError.set(true);
      },
    });
  }

  loadMoreCatalogProjects(): void {
    this.loadCatalogProjects(false);
  }

  private resetCatalogProjectFilter(): void {
    this.catalogProjectsRequestSerial += 1;
    this.catalogProjectId.set('');
    this.catalogProjectSearch.set('');
    this.catalogProjects.set([]);
    this.catalogProjectsLoading.set(false);
    this.catalogProjectsError.set(false);
    this.catalogProjectsNextCursor.set(null);
  }

  onScopeFilter(value: string | null): void {
    if (value === 'scope-all' || value === 'projects' || value === 'unavailable') {
      this.scopeFilter.set(value);
    } else {
      this.scopeFilter.set('all');
    }
    this.refresh();
  }

  onAutomaticFilter(value: string | null): void {
    this.automaticFilter.set(value === 'automatic' || value === 'manual' ? value : 'all');
    this.refresh();
  }

  onOwnershipFilter(value: string | null): void {
    this.ownershipFilter.set(value === 'mine' || value === 'shared' ? value : 'all');
    this.refresh();
  }

  onVisibilityFilter(value: string | null): void {
    this.visibilityFilter.set(value === 'private' || value === 'public' ? value : 'all');
    this.refresh();
  }

  // ===== Form Methods =====

  openCreateForm(): void {
    this.resetFormData();
    this.resetGenericForm(null);
    this.editingId.set(null);
    this.showForm.set(true);
    this.formTestResult.set(null);
    this.cancelGenerateSshKey();
    this.closePublicKeyDialog();
    if (this.capabilities.datasourceScopeAutoAttachAvailable()) {
      this.loadScopeTargets(true);
      this.loadContextScopeTarget();
    }
  }

  openEditForm(ds: Datasource): void {
    // Nothing on the form may change a platform-owned row but a project's
    // knowledge base; the server would refuse the save.
    if (isPlatformOwned(ds) && platformOwnedKind(ds) !== PROJECT_KB) return;
    this.editingOriginal = ds;
    this.resetPicker(ds);
    this.resetGenericForm({
      connection_url: ds.connection_url,
      connection_url_redacted: ds.connection_url_redacted,
      config: ds.config,
    });
    this.formData = {
      name: ds.name,
      tool_name: ds.tool_name || '',
      type: ds.type,
      connection_url: ds.connection_url || '',
      description: ds.description || '',
      cli_hint: ds.cli_hint || '',
      default_branch: ds.default_branch || '',
      root_path: ds.config?.root_path || '',
      // Legacy repository connectors created before the forge field existed
      // have empty config; fall back to inferring from the stored URL so
      // github.com/gitlab.com connectors don't open blank with Save disabled.
      forge: ds.config?.forge || this.inferForgeFromUrl(ds.connection_url || ''),
      // MCP credentials, including transport, are redacted by REST. Default
      // the editor to remote HTTP and preserve the stored credential object
      // unless the user enters replacement connection details.
      mcpTransport: 'http',
      mcpToken: '',
      mcpHeaders: [],
      serverQuestions: storedServerQuestions(ds.config),
      is_global: ds.is_global ?? false,
      read_only: ds.read_only ?? null,
      scope_mode: ds.scope_mode ?? 'all',
      auto_attach: ds.auto_attach ?? false,
      policy_revision: ds.policy_revision ?? 1,
    };
    this.connectionUrlDirty = false;
    this.ensureServerQuestionsDefault();
    this.formProjectIds.set(new Set(ds.project_ids ?? []));
    this.scopeSelectionInitialized = (ds.project_ids?.length ?? 0) > 0;
    // F3 (knowledge-base/knowledge/multi_tenancy.md): credentials never come back from the
    // API. The user re-enters them only if they want to change the stored
    // value — submitting blank fields leaves the secret untouched.
    this.formCredentials = { username: '', password: '' };
    // Email: the non-secret tier/scoping config round-trips; the imap/smtp
    // endpoints live inside the redacted credentials and stay blank.
    this.emailForm = this.defaultEmailForm();
    if (ds.type === 'email') {
      const cfg = ds.config ?? {};
      if (cfg.backend === 'microsoft_graph') {
        Object.assign(this.emailForm, {provider: cfg.backend, tenant_id: cfg.tenant_id, client_id: cfg.client_id,
          mailbox: cfg.mailbox, expires_on: cfg.expires_on, certificate: cfg.certificate ?? '', savedGraph: true, auth: 'keep'});
      }
      this.emailForm.access = cfg.access ?? 'draft';
      this.emailForm.folders = (cfg.folders ?? []).join(', ');
      this.emailForm.drafts_folder = cfg.drafts_folder ?? 'Drafts';
      this.emailForm.from_address = cfg.from_address ?? '';
      this.emailForm.tls_pins = {...cfg.tls_pins};
      this.emailForm.send_limit = cfg.send_limit?.toString() ?? '';
      this.emailForm.signature = cfg.signature ?? '';
      this.emailForm.allow_all_recipients = cfg.allow_all_recipients === true;
      this.emailForm.recipient_allowlist = (cfg.recipient_allowlist ?? []).join(', ');
      this.emailForm.unattended_send = cfg.unattended_send ?? false;
    }
    // Repository auth: pick the right tab based on cli_hint so the user
    // sees the same auth method they'd previously configured, but the
    // SSH key field stays blank for the same "leave blank to keep" reason.
    if (this.isGitBackedType(ds.type)) {
      this.gitAuthMethod = ds.cli_hint?.includes('ssh') ? 'ssh' : 'token';
      this.gitSshKey = '';
    } else {
      this.gitAuthMethod = 'token';
      this.gitSshKey = '';
    }
    // SSH endpoint and pins are non-secret config and round-trip.
    this.sshHost = ds.config?.host ?? '';
    this.sshUser = ds.config?.user ?? '';
    this.sshPort = ds.config?.port ? String(ds.config.port) : '';
    this.sshKnownHosts = ds.config?.known_hosts ?? '';
    this.repoUpstreamCa = ds.config?.upstream_ca ?? '';
    // ENV names can round-trip; blank values preserve the saved credentials.
    this.envVars = ds.type === 'credentials'
      ? (ds.env_var_names ?? []).map(key => ({key, value: ''}))
      : [];
    // Credential-file types: contents never come back from the API (F3
    // redaction), so the textareas stay blank. The user re-pastes only
    // if they want to replace the stored value.
    this.kubeconfigContent = '';
    this.genericFiles = [];
    this.mcpTransportDirty = false;
    this.forgeDirty = false;
    this.editingId.set(ds.id);
    this.showForm.set(true);
    this.formTestResult.set(null);
    this.cancelGenerateSshKey();
    this.closePublicKeyDialog();
    // Native project knowledge policy is server-owned and already complete in
    // the management row. Ordinary connector edits load addable/retained
    // targets before their controls or Save become available.
    if (
      this.capabilities.datasourceScopeAutoAttachAvailable() &&
      !this.isNativeProjectConnector()
    ) {
      this.loadScopeTargets(true);
    }
  }

  closeForm(): void {
    this.showForm.set(false);
    this.editingId.set(null);
    this.formTestResult.set(null);
    this.showPublishConfirm.set(false);
    this.cancelGenerateSshKey();
    this.closePublicKeyDialog();
    this.scopeTargetsRequestSerial += 1;
    this.scopeTargetsLoading.set(false);
    this.scopeTargetsError.set(false);
    this.resetFormData();
    this.resetGenericForm(null);
  }

  /** A fresh generic form; `existing` is what an edit prefills (no secrets). */
  private resetGenericForm(existing: ExistingConnector | null): void {
    this.genericFormExisting = existing;
    this.genericFormPreview.set(false);
    this.genericFormValue.set(null);
    this.genericFormError.set(null);
  }

  onScopeModeChange(mode: DatasourceScopeMode): void {
    this.formData.scope_mode = mode;
  }

  /** A platform-owned connector (a project's own knowledge base or cloud
   *  folder, a user's own): its policy is SRW's, never the form's. */
  isNativeProjectConnector(ds: Datasource | null = this.editingOriginal): boolean {
    return isPlatformOwned(ds);
  }

  onProjectSearch(value: string): void {
    this.projectSearch.set(value);
    if (this.projectSearchTimer) clearTimeout(this.projectSearchTimer);
    this.projectSearchTimer = setTimeout(() => this.loadScopeTargets(true), 250);
  }

  loadScopeTargets(_reset = false): void {
    if (!this.capabilities.datasourceScopeAutoAttachAvailable()) {
      this.scopeTargetsRequestSerial += 1;
      this.scopeTargetsLoading.set(false);
      this.scopeTargetsError.set(false);
      return;
    }
    if (!this.showForm()) return;
    const serial = ++this.scopeTargetsRequestSerial;
    this.scopeTargetsLoading.set(true);
    this.scopeTargetsError.set(false);
    this.api.getLinkableDatasourceProjects({
      datasourceId: this.editingId() ?? undefined,
      q: this.projectSearch().trim() || undefined,
      limit: 50,
    }).subscribe({
      next: (response) => {
        if (serial !== this.scopeTargetsRequestSerial) return;
        const selectedItems = response.selected_items ?? [];
        this.scopeTargets.set([
          ...selectedItems,
          ...response.items.filter(item => !selectedItems.some(selected => selected.id === item.id)),
        ]);
        this.scopeTargetsNextCursor.set(response.next_cursor);
        if (this.editingId() && !this.scopeSelectionInitialized) {
          const linkedSource = selectedItems.length > 0 ? selectedItems : response.items;
          const linked = linkedSource.filter(item => item.linked || item.selected).map(item => item.id);
          this.formProjectIds.set(new Set(linked));
          this.scopeSelectionInitialized = true;
        } else if (!this.editingId() && !this.scopeSelectionInitialized) {
          const contextProjectId = this.route?.snapshot.queryParamMap.get('project');
          if (contextProjectId && response.items.some(item => item.id === contextProjectId && item.addable)) {
            this.formProjectIds.set(new Set([contextProjectId]));
            this.formData.scope_mode = 'projects';
            this.scopeSelectionInitialized = true;
          } else if (!contextProjectId) {
            this.scopeSelectionInitialized = true;
          }
        }
        this.scopeTargetsLoading.set(false);
      },
      error: () => {
        if (serial !== this.scopeTargetsRequestSerial) return;
        this.scopeTargetsLoading.set(false);
        this.scopeTargetsError.set(true);
      },
    });
  }

  loadMoreScopeTargets(): void {
    const cursor = this.scopeTargetsNextCursor();
    if (!cursor || this.scopeTargetsLoading()) return;
    const serial = ++this.scopeTargetsRequestSerial;
    this.scopeTargetsLoading.set(true);
    this.scopeTargetsError.set(false);
    this.api.getLinkableDatasourceProjects({
      datasourceId: this.editingId() ?? undefined,
      q: this.projectSearch().trim() || undefined,
      cursor,
      limit: 50,
    }).subscribe({
      next: (response) => {
        if (serial !== this.scopeTargetsRequestSerial) return;
        const current = this.scopeTargets();
        const incoming = [...(response.selected_items ?? []), ...response.items];
        this.scopeTargets.set([
          ...current,
          ...incoming.filter(item => !current.some(old => old.id === item.id)),
        ]);
        this.scopeTargetsNextCursor.set(response.next_cursor);
        this.scopeTargetsLoading.set(false);
      },
      error: () => {
        if (serial !== this.scopeTargetsRequestSerial) return;
        this.scopeTargetsLoading.set(false);
        this.scopeTargetsError.set(true);
      },
    });
  }

  /** Resolve a route-provided project independently of the first catalog
   * page. GET project + members is enough to prove the same owner/admin
   * authority enforced by connector creation, without widening backend APIs. */
  private loadContextScopeTarget(): void {
    const projectId = this.route?.snapshot.queryParamMap.get('project');
    if (!projectId || this.editingId() || !this.showForm()) return;
    const serial = ++this.contextScopeTargetRequestSerial;
    forkJoin({
      project: this.api.getProject(projectId),
      members: this.api.getProjectMembers(projectId),
    }).subscribe(({project, members}) => {
      if (
        serial !== this.contextScopeTargetRequestSerial ||
        !this.showForm() || this.editingId() ||
        this.route?.snapshot.queryParamMap.get('project') !== projectId
      ) return;
      const user = this.userService.currentUser();
      const role = project?.user_role ?? members.find(member => member.user_id === user?.id)?.role;
      const addable = !!project && (!!user?.is_admin || role === 'owner');
      if (project && addable) {
        const target: LinkableDatasourceProject = {
          id: project.id,
          name: project.name,
          is_default: project.is_default,
          user_role: role ?? null,
          addable: true,
          retained_only: false,
          linked: false,
        };
        this.scopeTargets.update(current => current.some(item => item.id === target.id)
          ? current.map(item => item.id === target.id ? target : item)
          : [target, ...current]);
        this.formProjectIds.set(new Set([projectId]));
        this.formData.scope_mode = 'projects';
      }
      this.scopeSelectionInitialized = true;
    });
  }

  toggleScopeProject(project: LinkableDatasourceProject): void {
    const current = this.formProjectIds();
    const next = new Set(current);
    if (next.has(project.id)) {
      const wasLinked = this.editingOriginal?.project_ids?.includes(project.id) ?? false;
      if (
        wasLinked &&
        !confirm(this.transloco.translate('datasources.form.removeProjectWarning', {name: this.projectNameOf(project.name, project.id)}))
      ) return;
      next.delete(project.id);
    } else if (project.addable) {
      next.add(project.id);
    }
    this.formProjectIds.set(next);
  }

  // ===== SSH Key Generation =====

  /**
   * Entry point for the Generate button. Asks for confirmation if the
   * textarea already has content (so a hand-pasted key in progress isn't
   * silently wiped); otherwise generates immediately.
   */
  onGenerateSshKeyClick(): void {
    if (this.isGeneratingKey()) return;
    if (this.gitSshKey.trim()) {
      this.showGenerateConfirm.set(true);
      return;
    }
    void this.runGenerateSshKey();
  }

  confirmGenerateSshKey(): void {
    this.showGenerateConfirm.set(false);
    void this.runGenerateSshKey();
  }

  cancelGenerateSshKey(): void {
    this.showGenerateConfirm.set(false);
  }

  closePublicKeyDialog(): void {
    this.showPublicKeyDialog.set(false);
    this.publicKeyCopied.set(false);
    if (this.copiedResetTimer) {
      clearTimeout(this.copiedResetTimer);
      this.copiedResetTimer = null;
    }
  }

  copyPublicKey(): void {
    const text = this.generatedPublicKey();
    if (!text) return;
    const finish = () => {
      this.publicKeyCopied.set(true);
      if (this.copiedResetTimer) clearTimeout(this.copiedResetTimer);
      this.copiedResetTimer = setTimeout(() => this.publicKeyCopied.set(false), 2500);
    };
    if (typeof navigator !== 'undefined' && navigator.clipboard?.writeText) {
      navigator.clipboard.writeText(text).then(finish).catch((err) => {
        console.error('Clipboard write failed:', err);
      });
    } else {
      // Fallback for environments without the async clipboard API
      try {
        const ta = document.createElement('textarea');
        ta.value = text;
        ta.style.position = 'fixed';
        ta.style.opacity = '0';
        document.body.appendChild(ta);
        ta.select();
        document.execCommand('copy');
        document.body.removeChild(ta);
        finish();
      } catch (err) {
        console.error('Clipboard fallback failed:', err);
      }
    }
  }

  private runGenerateSshKey(): Promise<void> {
    this.isGeneratingKey.set(true);
    const comment = this.buildSshKeyComment();
    return new Promise((resolve) => {
      this.api.generateSshKey(comment).subscribe((result) => {
        this.isGeneratingKey.set(false);
        if (!result) {
          this.errorMessage.set(
            this.transloco.translate('datasources.sshKeyDialog.generateFailed'),
          );
          resolve();
          return;
        }
        this.gitSshKey = result.private_key;
        this.generatedPublicKey.set(result.public_key);
        this.publicKeyCopied.set(false);
        this.showPublicKeyDialog.set(true);
        resolve();
      });
    });
  }

  private buildSshKeyComment(): string {
    const name = (this.formData.name || '').trim();
    return name ? `${name} (srw)` : 'srw';
  }

  onTypeChange(): void {
    // Reset URL placeholder trigger
    this.formTestResult.set(null);
    // Entering the URL before switching to 'repository' left forge blank
    // forever, since onConnectionUrlChange only infers for that type. Catch
    // up now — unless the user already made an explicit choice.
    if (this.formData.type === 'repository' && !this.forgeDirty) {
      this.formData.forge = this.inferForgeFromUrl(this.formData.connection_url);
    }
  }

  onTypeSelect(value: DatasourceType | null): void {
    if (value) {
      if (value !== this.formData.type) this.resetPicker();
      this.formData.type = value;
      // A driver forced read-only (the KB) saves read-only: formReadOnly().
      this.genericFormValue.set(null);
      this.genericFormError.set(null);
      // Mailboxes are private-only; the server rejects is_global for email.
      if (value === 'email') this.formData.is_global = false;
      this.onTypeChange();
      this.ensureServerQuestionsDefault();
    }
  }

  /** Whether the form edits an MCP connector: the remote type, or a driver
   *  (managed or registered) whose tools are an MCP server's. */
  isMcpForm(): boolean {
    return this.formData.type === 'mcp' || this.formDriver()?.tool_category === 'mcp';
  }

  /** "Follow the default", naming the default when this user may read it. */
  serverQuestionsInheritKey(): string {
    switch (this.adminSettings.mcpServerQuestions()?.default) {
      case 'decline':
        return 'datasources.form.serverQuestionsInheritDecline';
      case 'accept':
        return 'datasources.form.serverQuestionsInheritAccept';
      default:
        return 'datasources.form.serverQuestionsInherit';
    }
  }

  /** Read the installation default once, for an admin opening an MCP form. */
  private ensureServerQuestionsDefault(): void {
    if (this.serverQuestionsDefaultRequested || !this.isMcpForm()) return;
    if (!this.userService.currentUser()?.is_admin) return;
    if (this.adminSettings.mcpServerQuestions()) return;
    this.serverQuestionsDefaultRequested = true;
    this.adminSettings.loadMcpServerQuestions();
  }

  /**
   * An MCP connector's config with its server-questions choice: the key
   * beside the driver's own config (a managed server's url and access),
   * left out when the connector follows the default. A remote server has
   * no other config, so it sends one only for a choice, or to clear a
   * stored one on edit.
   */
  private withServerQuestions(config: DatasourceConfig | undefined): DatasourceConfig | undefined {
    // The generic form has not reported yet: leave the column untouched
    // rather than replace a managed server's config with this key alone.
    if (config === undefined && this.useGenericForm()) return undefined;
    const base: DatasourceConfig = {...(config ?? {})};
    delete base.server_questions;
    const chosen = this.formData.serverQuestions;
    if (chosen !== 'inherit') return {...base, server_questions: chosen};
    if (config !== undefined) return base;
    const stored = this.editingId() !== null ? this.editingOriginal?.config : null;
    return stored?.server_questions ? base : undefined;
  }

  onMcpTransportSelect(value: string | null): void {
    if (value === 'http' || value === 'sse') {
      this.mcpTransportDirty =
        this.mcpTransportDirty || this.formData.mcpTransport !== value;
      this.formData.mcpTransport = value;
      this.invalidateCatalog();
      this.formTestResult.set(null);
    }
  }

  onGitAuthMethodChange(value: string | null): void {
    this.gitAuthMethod = value === 'ssh' ? 'ssh' : 'token';
  }

  /** Connection-URL input handler (shared by every non-generic type). For
   *  repository connectors this also (re)derives `forge` from the host:
   *  github.com/gitlab.com default automatically; every other host — every
   *  self-hosted Gitea or GitLab included — is left blank so `canSave()`
   *  blocks submission until the user picks one explicitly, rather than
   *  letting the server 400 (self-hosted Gitea and GitLab are
   *  indistinguishable by URL alone; see orchestrator/main.py
   *  `_normalize_repository_config`).
   *
   *  Skipped once forgeDirty (the user explicitly picked one via
   *  onForgeSelect): re-inferring on every keystroke would silently
   *  overwrite a deliberate choice and re-disable Save. */
  onConnectionUrlChange(value: string = this.formData.connection_url): void {
    this.connectionUrlDirty = !this.editingOriginal ||
      value !== (this.editingOriginal.connection_url ?? '');
    if (this.formData.type === 'repository' && value !== this.formData.connection_url) {
      // A pinned host key names the old URL's host; the server would refuse it.
      this.sshKnownHosts = '';
    }
    if (this.formData.type === 'mcp') this.invalidateCatalog();
    this.formData.connection_url = value;
    if (this.formData.type === 'repository' && !this.forgeDirty) {
      this.formData.forge = this.inferForgeFromUrl(value);
    }
  }

  private inferForgeFromUrl(url: string): RepositoryForge | '' {
    let host = '';
    try {
      host = new URL(url).hostname.toLowerCase();
    } catch {
      return '';
    }
    if (host === 'github.com' || host === 'www.github.com') return 'github';
    if (host === 'gitlab.com' || host === 'www.gitlab.com') return 'gitlab';
    return '';
  }

  onForgeSelect(value: string | null): void {
    const next =
      value === 'github' || value === 'gitea' || value === 'gitlab' ? value : '';
    this.forgeDirty = this.forgeDirty || this.formData.forge !== next;
    this.formData.forge = next;
  }

  /**
   * Visibility badge for a datasource. Three real states:
   *  - is_global → shared with all users, agents run against its stored
   *    credentials ("Global"); only admins/system-seeding can create these
   *  - job_id    → scoped to a single job ("Job")
   *  - otherwise → owner-only, attachable via the picker ("Private")
   *
   * NOTE: this badge previously keyed off `job_id` alone, so an ordinary
   * private datasource (is_global=false, job_id=null) rendered "Global" —
   * a display-only mislabel, not an actual visibility bug.
   */
  scopeLabelKey(ds: Datasource): string {
    if (ds.is_global) return 'datasources.table.scopeGlobal';
    if (ds.job_id) return 'datasources.table.scopeJob';
    return 'datasources.table.scopePrivate';
  }

  scopeTone(ds: Datasource): BadgeTone {
    if (ds.is_global) return 'accent';
    if (ds.job_id) return 'neutral';
    return 'info';
  }

  private projectCount(ds: Datasource): number {
    return ds.project_count ?? ds.project_ids?.length ?? 0;
  }

  availabilityLabel(ds: Datasource): string {
    if ((ds.scope_mode ?? 'all') === 'all') {
      return this.transloco.translate('datasources.table.availabilityAll');
    }
    const count = this.projectCount(ds);
    if (count === 0) return this.transloco.translate('datasources.table.availabilityNone');
    // Shared rows expose only caller-visible associations. A numeric subset
    // would look like the connector's complete scope, so reserve counts for
    // creators/admins and use the non-enumerating label for other callers.
    const canSeeCompleteScope = this.isOwnedByCurrentUser(ds) || !!this.userService.currentUser()?.is_admin;
    if (!canSeeCompleteScope || (ds.project_count === undefined && ds.project_ids === undefined)) {
      return this.transloco.translate('datasources.table.availabilityScoped');
    }
    return this.transloco.translate(
      count === 1 ? 'datasources.table.availabilityProject' : 'datasources.table.availabilityProjects',
      {count},
    );
  }

  availabilityTone(ds: Datasource): BadgeTone {
    if ((ds.scope_mode ?? 'all') === 'all') return 'info';
    return this.projectCount(ds) === 0 ? 'warning' : 'neutral';
  }

  isOwnedByCurrentUser(ds: Datasource): boolean {
    return !!ds.created_by && ds.created_by === this.userService.currentUser()?.id;
  }

  dsTypeTone(type: DatasourceType | string): BadgeTone {
    switch (type) {
      case 'generic':
        return 'accent';
      case 'repository':
      case 'postgresql':
      case 'mcp':
        return 'info';
      case 'kb':
        return 'accent';
      case 'neo4j':
        return 'success';
      case 'webdav':
      case 'email':
        return 'warning';
      case 'mongodb':
        return 'neutral';
      case 'kubeconfig':
      case 'ssh_key':
      case 'generic_file':
        // Credential-file types share a tone so the table groups them visually.
        return 'warning';
      default:
        return 'neutral';
    }
  }

  /** Which confirmation the pending save needs.
   *  'name' — read-write publish or RO→RW flip (typed-name gate)
   *  'warn' — newly public, read-only (plain warning)
   *  null   — private saves, unpublish, RW→RO (exposure-reducing) */
  publishConfirmTier(): 'name' | 'warn' | null {
    if (!this.formData.is_global) return null;
    const prev = this.editingId() ? this.editingOriginal : null;
    const wasPublic = prev?.is_global === true;
    // A driver with no read-only level (an MCP server) was read-write
    // whatever its stored flag says; saving the flag to match needs no gate.
    const wasRw = wasPublic && (prev?.read_only === false || !this.offersReadOnly());
    const isRw = !this.formReadOnly();
    if (isRw && !wasRw) return 'name';
    if (!wasPublic) return 'warn';
    return null;
  }

  saveForm(): void {
    if (!this.formData.name) return;
    if (this.supportsToolSelection() && this.picker.mode() === 'selected' && !this.picker.names().size &&
        !confirm(this.transloco.translate('datasources.form.tools.confirm'))) return;
    const tier = this.publishConfirmTier();
    if (tier) {
      this.publishConfirmName.set(tier === 'name' ? this.formData.name : null);
      this.showPublishConfirm.set(true);
      return;
    }
    this.doSave();
  }

  onPublishConfirmed(): void {
    this.showPublishConfirm.set(false);
    this.doSave();
  }

  private connectionUrlForPayload(): string | undefined {
    // Blank there means unchanged on an edit, and none on a create.
    if (this.useGenericForm()) return this.genericFormValue()?.connection_url;
    if (
      this.editingId() && this.editingOriginal?.connection_url_redacted &&
      !this.connectionUrlDirty
    ) {
      return undefined;
    }
    return this.formData.connection_url || undefined;
  }

  /** One source of truth for the create and create-then-test policy payload. */
  private createAvailabilityPolicy(): Partial<Pick<
    DatasourceCreateRequest,
    'scope_mode' | 'project_ids' | 'auto_attach'
  >> {
    if (!this.capabilities.datasourceScopeAutoAttachAvailable()) return {};
    return {
      scope_mode: this.formData.scope_mode ?? undefined,
      project_ids: this.formData.scope_mode === 'projects'
        ? [...this.formProjectIds()]
        : [],
      auto_attach: this.formData.auto_attach,
    };
  }

  doSave(): void {
    if (!this.formData.name) return;

    // Warn when creating a repository without credentials
    if (this.formData.type === 'repository' && this.buildCredentials()?.['read_only']) {
      const confirmed = confirm(this.transloco.translate('datasources.messages.repoNoAuthConfirm'));
      if (!confirmed) return;
    }

    this.isSaving.set(true);
    this.clearMessages();

    const editId = this.editingId();
    const creds = this.buildCredentials();

    if (editId) {
      const previousProjectIds = new Set(this.editingOriginal?.project_ids ?? []);
      const currentProjectIds = this.formProjectIds();
      const projectSetChanged =
        previousProjectIds.size !== currentProjectIds.size ||
        [...previousProjectIds].some(id => !currentProjectIds.has(id));
      const update: DatasourceUpdateRequest = {
        name: this.formData.name,
        // Sent as typed, an empty field included: undefined would mean
        // "unchanged", and a description or hint could never be cleared
        // (the description is what the agent's README says it is for).
        description: (this.formData.description ?? '').trim(),
        credentials: creds,
        cli_hint: this.isEnvType() ? (this.formData.cli_hint ?? '').trim() : undefined,
        default_branch: this.formData.default_branch || undefined,
        config: this.buildTypeConfig(),
        is_global: this.formData.is_global,
        read_only: this.savedReadOnly(),
      };
      const connectionUrl = this.connectionUrlForPayload();
      if (connectionUrl !== undefined) update.connection_url = connectionUrl;
      // Sent only when it changed: a connector SRW keeps refuses the field,
      // and an empty field clears it (null), the connector's name again.
      const toolName = (this.formData.tool_name ?? '').trim() || null;
      if (toolName !== (this.editingOriginal?.tool_name ?? null)) update.tool_name = toolName;
      if (
        this.capabilities.datasourceScopeAutoAttachAvailable() &&
        !this.isNativeProjectConnector()
      ) {
        update.scope_mode = this.formData.scope_mode ?? undefined;
        update.auto_attach = this.formData.auto_attach;
        update.policy_revision = this.formData.policy_revision ?? undefined;
        // In all-mode omission preserves existing sharing/settings links. A
        // project-scoped update is a full-set policy edit.
        update.project_ids = this.formData.scope_mode === 'projects' || projectSetChanged
          ? [...currentProjectIds]
          : undefined;
      }

      if (this.supportsToolSelection() && this.picker.change()) update.tool_selection = this.picker.change();
      this.api.updateDatasource(editId, update).subscribe({
        next: (result) => {
          this.isSaving.set(false);
          if (result) {
            // What the update changed beyond what was asked (a stored
            // variable no connector may set, dropped) is the server's text.
            const notices = (result.notices ?? []).join(' ');
            const updated = this.transloco.translate('datasources.messages.updated');
            this.successMessage.set(notices ? `${updated} ${notices}` : updated);
            // A user can reopen the row before the catalog refresh returns.
            // Give that edit the committed selection and revision immediately.
            if (result.tool_selection) {
              const rows = isPlatformOwned(result) ? this.keptDatasources : this.datasources;
              rows.update(items => items.map(row => row.id === editId ? {...row, ...result} : row));
            }
            this.closeForm();
            this.refresh();
          } else {
            this.errorMessage.set(this.transloco.translate('datasources.messages.updateFailed'));
          }
        },
        error: (err) => {
          this.isSaving.set(false);
          if (this.showGenericFormError(err)) return;
          // Surface the server detail (e.g. the publish-capability 403)
          // instead of the generic message — mirrors the create path.
          this.errorMessage.set(
            this.refusalText(err) || this.transloco.translate('datasources.messages.updateError'),
          );
        },
      });
    } else {
      const create: DatasourceCreateRequest = {
        name: this.formData.name,
        tool_name: (this.formData.tool_name ?? '').trim() || undefined,
        type: this.formData.type,
        connection_url: this.connectionUrlForPayload(),
        description: this.formData.description || undefined,
        credentials: creds,
        cli_hint: this.formData.cli_hint || undefined,
        default_branch: this.formData.default_branch || undefined,
        config: this.buildTypeConfig(),
        is_global: this.formData.is_global,
        read_only: this.savedReadOnly(),
        ...this.createAvailabilityPolicy(),
      };

      if (this.supportsToolSelection() && this.picker.change()) create.tool_selection = this.picker.change();
      this.api.createDatasource(create).subscribe({
        next: (result) => {
          this.isSaving.set(false);
          this.successMessage.set(this.transloco.translate('datasources.messages.created', {name: result.name}));
          this.closeForm();
          this.refresh();
        },
        error: (err) => {
          this.isSaving.set(false);
          if (this.showGenericFormError(err)) return;
          const detail = err?.error?.detail;
          this.errorMessage.set(detail || this.transloco.translate('datasources.messages.createFailed'));
        },
      });
    }
  }

  /** In the generic form the API's refusal shows at the field its pointer
   *  names (or above the form); true when it took the error. */
  private showGenericFormError(err: unknown): boolean {
    if (!this.useGenericForm()) return false;
    const error = connectorFormError(err);
    if (!error) return false;
    this.genericFormError.set({...error, message: this.refusalText(err)!});
    return true;
  }

  /** The API's refusal in words, or null when it sent none. */
  private refusalText(err: unknown): string | null {
    if (asksForSecretAgain(err)) return this.transloco.translate('datasources.form.secretAgain');
    return connectorFormError(err)?.message ?? null;
  }

  picker = new McpPicker();
  private discovery = 0;

  supportsToolSelection(): boolean {
    const driver = this.formDriver();
    return this.formData.type === 'mcp' || (!!driver?.service?.['mcp'] &&
      driver.trust.tier === 'managed' && driver.delivery_forms.includes('mcp_client'));
  }

  canLoadMcpTools(): boolean {
    return !this.isTesting() && (this.useGenericForm()
      ? this.genericFormValue()?.problems.length === 0
      : !!this.formData.connection_url.trim() || !!this.editingId());
  }

  private resetPicker(ds?: Datasource): void {
    this.discovery++;
    this.isTesting.set(false);
    this.picker = new McpPicker(ds?.tool_selection);
  }

  invalidateCatalog(): void {
    this.discovery++;
    this.isTesting.set(false);
    this.formTestResult.set(null);
    if (this.picker.catalog()) this.picker.stale.set(true);
  }

  loadMcpTools(): void {
    if (!this.canLoadMcpTools()) return;
    const request = ++this.discovery;
    this.isTesting.set(true);
    this.formTestResult.set(null);
    const failed = (err?: unknown) => {
      if (request !== this.discovery) return;
      this.isTesting.set(false);
      this.picker.stale.set(true);
      this.formTestResult.set({status: 'error', message: this.transloco.translate(
        asksForSecretAgain(err) ? 'datasources.form.secretAgain' : 'datasources.form.tools.failed',
      )});
    };
    this.api.discoverMcpTools({
      type: this.formData.type,
      datasource_id: this.editingId() ?? undefined,
      connection_url: this.connectionUrlForPayload(),
      credentials: this.buildCredentials(),
      config: this.buildTypeConfig(),
      read_only: this.savedReadOnly(),
    }).pipe(takeUntilDestroyed(this.destroyRef)).subscribe({
      next: result => {
        if (request !== this.discovery) return;
        if (!result.complete) return failed();
        this.picker.catalog.set(result);
        this.picker.stale.set(false);
        this.isTesting.set(false);
        this.formTestResult.set({status: 'ok', message: this.transloco.translate(
          'datasources.form.tools.loaded', {count: result.tools.length},
        )});
      },
      error: failed,
    });
  }

  testFromForm(): void {
    if (this.supportsToolSelection() && (!this.editingId() || this.formData.type !== 'mcp')) {
      this.loadMcpTools();
      return;
    }
    // An existing connector is tested as the form edits it (formTestEdits);
    // a new one is saved first, then tested.
    const editId = this.editingId();
    if (editId) {
      this.isTesting.set(true);
      this.formTestResult.set(null);
      this.api.testDatasource(editId, this.formTestEdits()).subscribe({
        next: (result) => {
          this.isTesting.set(false);
          this.formTestResult.set(
            asksForSecretAgain(result)
              ? {...result!, message: this.transloco.translate('datasources.form.secretAgain')}
              : result ?? {status: 'error', message: this.transloco.translate('datasources.messages.testFailed')},
          );
        },
        error: () => {
          this.isTesting.set(false);
          this.formTestResult.set({ status: 'error', message: this.transloco.translate('datasources.messages.testFailed') });
        },
      });
    } else {
      // For new datasources, save first then test (email carries its
      // endpoints in credentials instead of a connection URL)
      if (!this.formData.name) return;
      if (!this.canTestFromForm()) return;
      this.isSaving.set(true);
      this.formTestResult.set(null);
      this.genericFormError.set(null);

      const create: DatasourceCreateRequest = {
        name: this.formData.name,
        tool_name: (this.formData.tool_name ?? '').trim() || undefined,
        type: this.formData.type,
        connection_url: this.connectionUrlForPayload(),
        description: this.formData.description || undefined,
        credentials: this.buildCredentials(),
        default_branch: this.formData.default_branch || undefined,
        config: this.buildTypeConfig(),
        ...this.createAvailabilityPolicy(),
      };

      this.api.createDatasource(create).subscribe({
        next: (created) => {
          this.isSaving.set(false);
          if (created) {
            const createdPolicy: Datasource = {
              ...created,
              scope_mode: created.scope_mode ?? create.scope_mode,
              auto_attach: created.auto_attach ?? create.auto_attach,
              policy_revision: created.policy_revision ?? 1,
              project_ids: created.project_ids ?? create.project_ids ?? [],
            };
            this.editingOriginal = createdPolicy;
            this.formData.scope_mode = createdPolicy.scope_mode ?? this.formData.scope_mode;
            this.formData.auto_attach = createdPolicy.auto_attach ?? this.formData.auto_attach;
            this.formData.policy_revision = createdPolicy.policy_revision ?? 1;
            this.formProjectIds.set(new Set(createdPolicy.project_ids ?? []));
            this.editingId.set(created.id);
            this.refresh();
            // Now test
            this.isTesting.set(true);
            this.api.testDatasource(created.id).subscribe({
              next: (result) => {
                this.isTesting.set(false);
                this.formTestResult.set(result);
              },
              error: () => {
                this.isTesting.set(false);
                this.formTestResult.set({ status: 'error', message: this.transloco.translate('datasources.messages.testRequestFailed') });
              },
            });
          } else {
            this.errorMessage.set(this.transloco.translate('datasources.messages.createForTestFailed'));
          }
        },
        error: (err) => {
          this.isSaving.set(false);
          if (this.showGenericFormError(err)) return;
          this.errorMessage.set(this.transloco.translate('datasources.messages.createError'));
        },
      });
    }
  }

  // ===== Table Actions =====

  testDatasource(id: string): void {
    this.testingIds.update((s) => new Set(s).add(id));
    this.api.testDatasource(id).subscribe({
      next: (result) => {
        this.testingIds.update((s) => {
          const next = new Set(s);
          next.delete(id);
          return next;
        });
        if (result) {
          this.testResults.update((r) => ({ ...r, [id]: result }));
        }
      },
      error: () => {
        this.testingIds.update((s) => {
          const next = new Set(s);
          next.delete(id);
          return next;
        });
        this.testResults.update((r) => ({
          ...r,
          [id]: { status: 'error' as const, message: this.transloco.translate('datasources.messages.testFailed') },
        }));
      },
    });
  }

  reindexDatasource(ds: Datasource, full = false): void {
    if (
      ds.type !== 'kb' ||
      !this.canManage(ds) ||
      this.reindexingIds().has(ds.id)
    ) {
      return;
    }
    if (
      full &&
      !confirm(this.transloco.translate('datasources.table.fullReindexConfirm'))
    ) {
      return;
    }

    this.reindexingIds.update((ids) => new Set(ids).add(ds.id));
    this.clearMessages();
    this.api.reindexDatasource(ds.id, full).subscribe((result) => {
      this.reindexingIds.update((ids) => {
        const next = new Set(ids);
        next.delete(ds.id);
        return next;
      });
      if (result) {
        this.successMessage.set(
          this.transloco.translate('datasources.messages.reindexed', {
            name: ds.name,
            status: result.status,
          }),
        );
        this.loadIndexStatus(ds.id);
      } else {
        this.errorMessage.set(
          this.transloco.translate('datasources.messages.reindexFailed'),
        );
      }
    });
  }

  /** The connector whose Delete waits for the user to type its name. */
  readonly pendingDelete = signal<Datasource | null>(null);

  /** Delete asks first: it removes the connector, its stored credentials
   *  and every project's link to it, and cannot be undone. */
  deleteDatasource(ds: Datasource): void {
    if (!this.canDeleteRow(ds)) return;
    this.pendingDelete.set(ds);
  }

  confirmDelete(): void {
    const ds = this.pendingDelete();
    this.pendingDelete.set(null);
    if (ds) this.performDelete(ds);
  }

  private performDelete(ds: Datasource): void {
    this.clearMessages();
    this.api.deleteDatasource(ds.id).subscribe({
      next: (result) => {
        if (result) {
          this.successMessage.set(this.transloco.translate('datasources.messages.deleted', {name: ds.name}));
          this.refresh();
        } else {
          this.errorMessage.set(this.transloco.translate('datasources.messages.deleteFailed'));
        }
      },
      error: () => {
        this.errorMessage.set(this.transloco.translate('datasources.messages.deleteError'));
      },
    });
  }

  // ===== Helpers =====

  getTypeIcon(type: DatasourceType | string): string {
    return connectorTypeIcon(type);
  }

  maskUrl(url: string): string {
    try {
      return url.replace(/:([^/:@]+)@/, ':***@');
    } catch {
      return url;
    }
  }

  canManage(ds: Datasource): boolean {
    const user = this.userService.currentUser();
    return !!user && (user.is_admin === true || ds.created_by === user.id);
  }

  /** Edit: a manager's own rows, and of the platform-owned ones only a
   *  project's knowledge base, whose metadata and root path stay editable
   *  (the server refuses every other edit of a platform-owned row). */
  canEditRow(ds: Datasource): boolean {
    if (!this.canManage(ds)) return false;
    return !isPlatformOwned(ds) || platformOwnedKind(ds) === PROJECT_KB;
  }

  /** Delete: never a platform-owned row, which goes with its project or user. */
  canDeleteRow(ds: Datasource): boolean {
    return this.canManage(ds) && !isPlatformOwned(ds);
  }

  /** Who manages a platform-owned row ("Managed by its project"), or null. */
  managedLabelKey(ds: Datasource): string | null {
    return platformManagedLabelKey(ds, this.userService.currentUser()?.id ?? null);
  }

  indexStatusTone(status: DatasourceIndexStatus['status']): BadgeTone {
    switch (status) {
      case 'ready':
        return 'success';
      case 'indexing':
        return 'info';
      case 'partial':
        return 'warning';
      case 'failed':
        return 'danger';
      default:
        return 'neutral';
    }
  }

  indexStatusLabel(status: DatasourceIndexStatus): string {
    if (status.status === 'ready') {
      const sha = (status.indexed_commit || status.source_head || '').slice(0, 8);
      return this.transloco.translate('datasources.table.indexReady', {
        sha: sha || '—',
      });
    }
    return this.transloco.translate(
      `datasources.table.index${status.status[0].toUpperCase()}${status.status.slice(1)}`,
    );
  }

  formatIndexDate(value: string): string {
    const date = new Date(value);
    return Number.isNaN(date.getTime()) ? value : date.toLocaleString();
  }

  /** Percent complete for the current indexing run (clamped 0–100). */
  indexProgressPercent(status: DatasourceIndexStatus): number {
    const total = status.notes_total ?? 0;
    if (total <= 0) return 0;
    const done = Math.min(status.notes_done ?? 0, total);
    return Math.round((done / total) * 100);
  }

  /** The last run's line about skipped notes, or null when there is none. */
  indexAdvisory(status: DatasourceIndexStatus): string | null {
    return status.advisory?.trim() || null;
  }

  redactIndexError(value: string): string {
    return value
      .replace(/(https?:\/\/)[^/@\s]+@/gi, '$1***@')
      .replace(/\b(token|password|secret)=([^\s&]+)/gi, '$1=***')
      .slice(0, 240);
  }

  /** Re-fetch index status for KB rows still pending/indexing (poll tick). */
  private pollActiveIndexStatuses(): void {
    const statuses = this.indexStatuses();
    for (const ds of this.datasources()) {
      if (ds.type !== 'kb') continue;
      const state = statuses[ds.id]?.status;
      if (state === 'pending' || state === 'indexing') {
        this.loadIndexStatus(ds.id);
      }
    }
  }

  private loadIndexStatus(id: string): void {
    this.api.getDatasourceIndexStatus(id).subscribe((status) => {
      if (!status) return;
      this.indexStatuses.update((statuses) => ({...statuses, [id]: status}));
    });
  }

  // Env var editor methods
  addEnvVar(): void {
    this.envVars.push({ key: '', value: '' });
  }

  removeEnvVar(index: number): void {
    this.envVars.splice(index, 1);
  }

  addMcpHeader(): void {
    this.formData.mcpHeaders.push({key: '', value: ''});
  }

  removeMcpHeader(index: number): void {
    this.formData.mcpHeaders.splice(index, 1);
    this.invalidateCatalog();
  }

  /** The repository config keys this form renders (and so decides). */
  private static readonly REPOSITORY_FORM_CONFIG_KEYS: ReadonlySet<string> = new Set([
    'forge',
    'known_hosts',
    'upstream_ca',
  ]);

  /** The edited repository connector's stored config without the keys the
   *  form renders: kept as they are on save. A GitHub App's `github_app`
   *  goes with its credentials, so a new token or key drops it. */
  private unrenderedRepositoryConfig(): DatasourceConfig {
    const stored: DatasourceConfig =
      this.editingId() !== null ? this.editingOriginal?.config ?? {} : {};
    const kept: Record<string, unknown> = {};
    for (const [key, value] of Object.entries(stored)) {
      if (!DatasourceListComponent.REPOSITORY_FORM_CONFIG_KEYS.has(key)) {
        kept[key] = value;
      }
    }
    const replacing =
      this.gitAuthMethod === 'ssh' ? !!this.gitSshKey : !!this.formCredentials.password;
    if (replacing) delete kept['github_app'];
    return kept as DatasourceConfig;
  }

  /** Non-secret, type-specific config for the create/update/test payloads.
   *  `undefined` for types without config so the column stays untouched. */
  private buildTypeConfig(): DatasourceConfig | undefined {
    const config = this.buildDriverConfig();
    return this.isMcpForm() ? this.withServerQuestions(config) : config;
  }

  /** The driver's own config, as its form holds it. */
  private buildDriverConfig(): DatasourceConfig | undefined {
    if (this.useGenericForm()) {
      return this.genericFormValue()?.config as DatasourceConfig | undefined;
    }
    if (this.formData.type === 'kb') {
      return {root_path: this.formData.root_path.trim()};
    }
    if (this.formData.type === 'repository') {
      // canSave() already requires forge to be non-blank before this can be
      // reached from the UI; the `{}` fallback only guards a defensive call.
      // The config is replaced as a whole on update: keys this form does not
      // render (a GitHub App's `github_app`, set through the API) are kept.
      const config: DatasourceConfig = {
        ...this.unrenderedRepositoryConfig(),
        ...(this.formData.forge ? {forge: this.formData.forge} : {}),
      };
      if (this.gitAuthMethod === 'ssh' && this.sshKnownHosts.trim()) {
        config.known_hosts = this.sshKnownHosts.trim();
      }
      // The config is replaced as a whole on update: a CA the form did not
      // send would be dropped.
      if (this.gitAuthMethod === 'token' && this.repoUpstreamCa.trim()) {
        config.upstream_ca = this.repoUpstreamCa.trim();
      }
      return config;
    }
    if (this.formData.type === 'ssh_key') {
      // Always an object: clearing the host on edit must clear it server-side.
      const host = this.sshHost.trim();
      if (!host) return {};
      const config: DatasourceConfig = {host};
      if (this.sshUser.trim()) config.user = this.sshUser.trim();
      const port = this.sshPort.trim();
      if (port) config.port = /^\d+$/.test(port) ? Number(port) : port;
      if (this.sshKnownHosts.trim()) config.known_hosts = this.sshKnownHosts.trim();
      return config;
    }
    if (this.formData.type === 'email') {
      return {
        access: this.emailForm.access,
        folders: this.parseListInput(this.emailForm.folders),
        drafts_folder: this.emailForm.drafts_folder.trim() || 'Drafts',
        ...(this.emailForm.from_address.trim() ? {from_address: this.emailForm.from_address.trim()} : {}),
        ...(Object.keys(this.emailForm.tls_pins).length ? {tls_pins: this.emailForm.tls_pins} : {}),
        ...(this.emailForm.send_limit ? {send_limit: Number(this.emailForm.send_limit)} : {}),
        ...(this.emailForm.signature.trim() ? {signature: this.emailForm.signature.trim()} : {}),
        ...(this.emailHasWildcard() && this.emailForm.allow_all_recipients ? {allow_all_recipients: true} : {}),
        recipient_allowlist: this.parseListInput(this.emailForm.recipient_allowlist),
        unattended_send: this.emailForm.unattended_send,
      };
    }
    return undefined;
  }

  /** Split a comma-separated text input into trimmed, non-empty entries. */
  private parseListInput(value: string): string[] {
    return value
      .split(',')
      .map((entry) => entry.trim())
      .filter(Boolean);
  }

  private buildCredentials(): Record<string, unknown> | undefined {
    // F3: when editing, blank credentials mean "leave existing alone"
    // (the API never returns credentials, so the form can't show them
    // back). Returning undefined skips the credentials column in the
    // PUT body so the orchestrator preserves the stored secret.
    // The generic form applies the same rule per writeOnly field and slot.
    if (this.useGenericForm()) return this.genericFormValue()?.credentials;
    const isEditing = this.editingId() !== null;
    if (this.isEnvType()) {
      const envVarsObj: Record<string, string> = {};
      for (const ev of this.envVars) {
        if (ev.key.trim() && (this.formData.type !== 'credentials' || ev.value !== '')) {
          envVarsObj[ev.key.trim()] = ev.value;
        }
      }
      if (Object.keys(envVarsObj).length === 0) return undefined;
      return { env_vars: envVarsObj };
    }
    if (this.formData.type === 'mcp') {
      if (isEditing && !this.mcpCredentialsWereEntered()) {
        return undefined;
      }
      const credentials: Record<string, unknown> = {
        transport: this.formData.mcpTransport,
      };
      if (this.formData.mcpToken) {
        credentials['auth'] = {
          type: 'bearer',
          token: this.formData.mcpToken,
        };
        return credentials;
      }
      const headers = this.kvRowsToObject(this.formData.mcpHeaders);
      if (Object.keys(headers).length > 0) {
        credentials['auth'] = {type: 'headers', headers};
      }
      return credentials;
    }
    if (this.isGitBackedType()) {
      if (this.gitAuthMethod === 'ssh') {
        if (!this.gitSshKey) {
          return isEditing || this.formData.type === 'kb'
            ? undefined
            : {read_only: true};
        }
        return { auth_method: 'ssh', ssh_key: this.gitSshKey };
      } else {
        if (!this.formCredentials.password) {
          return isEditing || this.formData.type === 'kb'
            ? undefined
            : {read_only: true};
        }
        return { auth_method: 'token', token: this.formCredentials.password };
      }
    }
    if (this.formData.type === 'kubeconfig') {
      const contents = this.kubeconfigContent;
      if (!contents.trim()) return isEditing ? undefined : { files: [] };
      const file: CredentialFileEntry = { contents };
      return { files: [file] };
    }
    if (this.formData.type === 'ssh_key') {
      const contents = this.gitSshKey;
      if (!contents.trim()) return isEditing ? undefined : { files: [] };
      const file: CredentialFileEntry = { contents };
      return { files: [file] };
    }
    if (this.formData.type === 'email') {
      const mail = this.emailForm;
      if (mail.provider === 'microsoft_graph') {
        if (mail.auth === 'keep' && isEditing) return undefined;
        return {backend: 'microsoft_graph', tenant_id: mail.tenant_id.trim(), client_id: mail.client_id.trim(),
          mailbox: mail.mailbox.trim(), ...(mail.auth === 'generate' ? {generate_certificate: true} :
            {client_secret: mail.secret, expires_on: mail.expires_on})};
      }
      // F3 again: blank username+password on edit means "keep the stored
      // credentials" (which carry the imap/smtp endpoints too).
      if (isEditing && !this.formCredentials.username && !this.formCredentials.password) {
        return undefined;
      }
      const creds: Record<string, unknown> = {
        backend: 'imap_smtp',
        username: this.formCredentials.username,
        password: this.formCredentials.password,
        imap: {
          host: this.emailForm.imap_host.trim(),
          port: Number(this.emailForm.imap_port) || 993,
          security: this.emailForm.imap_security,
        },
      };
      // SMTP is only needed (and only validated) at the send tier.
      if (this.emailForm.access === 'send') {
        creds['smtp'] = {
          host: this.emailForm.smtp_host.trim(),
          port: Number(this.emailForm.smtp_port) || 587,
          security: this.emailForm.smtp_security,
        };
      }
      return creds;
    }
    if (this.formData.type === 'generic_file') {
      const entries: CredentialFileEntry[] = [];
      for (const f of this.genericFiles) {
        if (!f.target_path.trim() || f.contents.length === 0) continue;
        const entry: CredentialFileEntry = {
          contents: f.contents,
          target_path: f.target_path.trim(),
        };
        if (f.name.trim()) entry.name = f.name.trim();
        if (f.mode.trim()) entry.mode = f.mode.trim();
        if (f.env_var.trim()) entry.env_var = f.env_var.trim();
        entries.push(entry);
      }
      if (entries.length === 0) return isEditing ? undefined : { files: [] };
      return { files: entries };
    }
    if (!this.formCredentials.username && !this.formCredentials.password) return undefined;
    return {
      username: this.formCredentials.username || undefined,
      password: this.formCredentials.password || undefined,
    };
  }

  private kvRowsToObject(rows: KeyValueRow[]): Record<string, string> {
    const values: Record<string, string> = {};
    for (const row of rows) {
      const key = row.key.trim();
      if (key) values[key] = row.value;
    }
    return values;
  }

  private mcpCredentialsWereEntered(): boolean {
    return (
      this.mcpTransportDirty ||
      !!this.formData.mcpToken ||
      this.formData.mcpHeaders.some((row) => !!row.key.trim()) ||
      // A stored stdio server is retired (it no longer runs in the agent):
      // given a URL, it moves to the transport chosen here. REST hides its
      // transport, so the form's default http is no change of its own.
      (this.isStoredStdioServer() && !!this.formData.connection_url.trim())
    );
  }

  /** The MCP row being edited is a stored stdio server: a remote one
   *  always has a URL (a redacted one too), a stdio one never had one. */
  private isStoredStdioServer(): boolean {
    const original = this.editingOriginal;
    return (
      this.editingId() !== null &&
      original?.type === 'mcp' &&
      !original.connection_url &&
      !original.connection_url_redacted
    );
  }

  private resetFormData(): void {
    this.resetPicker();
    this.formData = {
      name: '',
      tool_name: '',
      type: 'generic',
      connection_url: '',
      description: '',
      cli_hint: '',
      default_branch: '',
      root_path: '',
      forge: '',
      mcpTransport: 'http',
      mcpToken: '',
      mcpHeaders: [],
      serverQuestions: 'inherit',
      is_global: false,
      read_only: null,
      scope_mode: null,
      auto_attach: false,
      policy_revision: null,
    };
    this.editingOriginal = null;
    this.formCredentials = { username: '', password: '' };
    this.emailForm = this.defaultEmailForm();
    this.gitAuthMethod = 'token';
    this.gitSshKey = '';
    this.sshHost = '';
    this.sshUser = '';
    this.sshPort = '';
    this.sshKnownHosts = '';
    this.repoUpstreamCa = '';
    this.envVars = [];
    this.mcpTransportDirty = false;
    this.forgeDirty = false;
    this.connectionUrlDirty = false;
    this.kubeconfigContent = '';
    this.genericFiles = [];
    this.formProjectIds.set(new Set());
    this.scopeSelectionInitialized = false;
    this.scopeTargets.set([]);
    this.scopeTargetsNextCursor.set(null);
    this.projectSearch.set('');
    this.contextScopeTargetRequestSerial += 1;
  }

  // ===== Generic file editor =====

  addGenericFile(): void {
    if (this.genericFiles.length >= 5) return;
    this.genericFiles.push({
      name: '',
      target_path: '',
      contents: '',
      mode: '0600',
      env_var: '',
    });
  }

  removeGenericFile(index: number): void {
    this.genericFiles.splice(index, 1);
  }

  // ===== File upload (reads selected file into a textarea client-side) =====

  /** Read a user-selected file into the target text variable. No multipart upload. */
  onUploadFile(evt: Event, target: 'kubeconfig' | 'ssh_key' | { file: number }): void {
    const input = evt.target as HTMLInputElement;
    const file = input.files?.[0];
    if (!file) return;
    // Hard-cap at 64KB to match the backend validator; surface a clear error otherwise.
    if (file.size > 64 * 1024) {
      this.errorMessage.set(
        this.transloco.translate('datasources.messages.fileTooLarge') ||
          'File exceeds 64 KB',
      );
      input.value = '';
      return;
    }
    const reader = new FileReader();
    reader.onload = () => {
      const text = typeof reader.result === 'string' ? reader.result : '';
      if (target === 'kubeconfig') {
        this.kubeconfigContent = text;
      } else if (target === 'ssh_key') {
        this.gitSshKey = text;
      } else if (typeof target === 'object' && 'file' in target) {
        const idx = target.file;
        if (this.genericFiles[idx]) {
          this.genericFiles[idx].contents = text;
          if (!this.genericFiles[idx].name) {
            this.genericFiles[idx].name = file.name;
          }
        }
      }
      input.value = '';
    };
    reader.onerror = () => {
      this.errorMessage.set('Failed to read file');
      input.value = '';
    };
    reader.readAsText(file);
  }

  private clearMessages(): void {
    this.successMessage.set(null);
    this.errorMessage.set(null);
    this.genericFormError.set(null);
  }
}
