import {SidebarToggleComponent} from '../../shell/sidebar-toggle/sidebar-toggle.component';
import {ProjectNamePipe} from '../../core/pipes/project-name.pipe';
import {WorkspacePickerComponent} from '../agent-settings/workspace-picker.component';
import {WorkspaceChoice} from '../../core/models/workspace-template.model';
import {choiceBackend, choiceRequestFields} from '../workspaces/workspace-template-utils';
import {workspaceCreationFields, workspacePreviewConfig} from "../agent-settings/workspace-selection";
import {AfterViewInit, Component, computed, effect, ElementRef, inject, Injector, linkedSignal, OnInit, signal, untracked, ViewChild} from '@angular/core';
import {ActivatedRoute, Router} from '@angular/router';
import {ApiService} from '../../core/services/api.service';
import {pickNewWorkProject} from '../../core/util/new-work-project';
import type {SessionToolGroupsResponse} from '../../core/services/api.service';
import {CapabilitiesService} from '../../core/services/capabilities.service';
import {FileHandlingService} from '../../core/services/file-handling.service';
import {JobArtifactService} from '../../core/services/job-artifact.service';
import {SessionListService} from '../../core/services/session-list.service';
import {UserService} from '../../core/services/user.service';
import {ErrorMessageService} from '../../core/services/error-message.service';
import {EffectiveModels, EligibleDatasource, Expert, ExpertDefaultsResponse, ExpertDetail, ExpertTemplateSource, JobCreateRequest, NetworkTier, Project, Thread} from '../../core/models/api.model';
import {FilePreview, UploadStatus} from '../../core/models/file.model';
import {hasGrant} from '../agent-settings/capability-gates';
import {AgentSettingsComponent} from '../agent-settings/agent-settings.component';
import {ExpertPickerComponent} from '../agent-settings/expert-picker.component';
import {executionManifest, inlineExpertSelection, templateInference, toYaml} from '../agent-settings/execution-request';
import {LatestLoad, PendingLoad, settleBeforeCreate} from '../agent-settings/settle-before-create';
import {PRIORITY_LEVELS, resolveEffectiveModels} from '../agent-settings/agent-settings.types';
import {ModelService} from '../../core/services/model.service';
import {TranslocoPipe} from '@jsverse/transloco';
import {StartTime} from '../../core/models/scheduled-job.model';
import {ScheduledJobsService} from '../../core/services/scheduled-jobs.service';
import {SettingsService} from '../../core/services/settings.service';
import {nextFullHour} from '../../core/util/zoned-time';
import {StartTimeFieldsComponent, startTimeProblem} from '../jobs/start-time-fields.component';
import {AppButtonComponent} from '../../ui/button';
import {AppIconButtonComponent} from '../../ui/icon-button';
import {AppIconComponent} from '../../ui/icon';
import {forkJoin} from 'rxjs';
import {ViewportService} from '../../core/services/viewport.service';

/**
 * Job Create component for submitting new jobs with file upload support.
 */
@Component({
  selector: 'app-job-create',
  standalone: true,
  imports: [
    ProjectNamePipe,
    SidebarToggleComponent, AgentSettingsComponent, WorkspacePickerComponent, ExpertPickerComponent,
    TranslocoPipe,
    StartTimeFieldsComponent,
    AppButtonComponent,
    AppIconButtonComponent,
    AppIconComponent,
  ],
  template: `
    <div class="job-create-container">
      <div class="header-bar">
        <app-sidebar-toggle />
        <span class="title">{{ 'jobs.create.title' | transloco }}</span>
        <app-button variant="secondary" size="sm" class="back-btn" (clicked)="cancel()">
          {{ 'jobs.create.backToJobs' | transloco }}
        </app-button>
      </div>

      <div class="form-container">
        <!-- Error Message -->
        @if (errorMessage() || settingsStillLoading() || memoryUnfinished()) {
          <div class="error-message">
            <span>{{ errorMessage() ?? ((memoryUnfinished() ? 'memoryPick.unfinished' : 'jobs.create.settingsStillLoading') | transloco) }}</span>
            <app-button variant="ghost" size="sm" (clicked)="clearError()">
              {{ 'jobs.create.dismiss' | transloco }}
            </app-button>
          </div>
        }

        <!-- novalidate: the page validates in onSubmit. Native constraint
             validation would also judge fields in collapsed sections (Expert →
             More renders every field, and a template value of 0 under a
             min="1" input blocked Create with an unfocusable error). -->
        <form novalidate (submit)="$event.preventDefault(); onSubmit()">
          <!-- (keydown.enter): Enter in a one-line settings field (connector
               search, number fields) must not create the job. The task fields
               are textareas, where Enter is a newline. -->
          <app-agent-settings [mailProject]="selectedProjectId()"
            (keydown.enter)="blockImplicitSubmit($event)"
            mode="job"
            [workspacePicker]="true"
            [pickerBackend]="pickerBackend()"
            [config]="workspaceConfig()"
            [resolvedToolset]="toolPreview()"
            [readsResolvedToolset]="true"
            [gatedCapabilities]="capabilities.grants() ?? null"
            [disabled]="isSubmitting()"
            [showProjectMemory]="projectHasSharedMemory()"
            [enumerateOnly]="expertDetail()?.enumerate_only ?? frameworkEnumerateOnly()"
            [settingsMatrix]="expertDetail()?.settings_matrix ?? frameworkSettingsMatrix()"
            [startingInference]="startingInference()"
            [effectiveModels]="resolvedEffectiveModels()"
            [datasources]="availableDatasources()"
            [loadingDatasources]="isLoadingDatasources()"
            [datasourceLoadError]="datasourceLoadError()"
            [datasourceContextKey]="datasourceContextKey()"
            [datasourceDefaultsEnabled]="capabilities.datasourceScopeAutoAttachAvailable()"
            [loadingExpert]="isLoadingExpertDetail()"
            [expertName]="selectedExpert()?.display_name ?? ''"
            [expertSource]="selectedExpertSource()"
            (settingsChange)="onSettingsChange()"
            (memoryChange)="memoryUnfinished.set(false); refreshManifest()"
            (retryDatasources)="loadDatasources()"
            (instructionsChange)="onInstructionsChange($event)"
          >
            <div settingsTop class="task-fields">
              <!-- One box for the job: the task text, its files and Create.
                   The text is the job's description; nothing else is asked. -->
              <div
                class="composer"
                data-testid="job-composer"
                [class.dragover]="isDragOver()"
                [class.disabled]="isSubmitting()"
                (dragover)="onDragOver($event)"
                (dragleave)="onDragLeave($event)"
                (drop)="onDrop($event)"
              >
                <textarea
                  #taskInput
                  class="composer-input"
                  data-testid="job-task"
                  rows="4"
                  [value]="formData.description"
                  (input)="onTaskInput($event)"
                  (keydown.control.enter)="submitFromKeyboard($event)"
                  (keydown.meta.enter)="submitFromKeyboard($event)"
                  [placeholder]="'jobs.create.taskPlaceholder' | transloco"
                  [attr.aria-label]="'jobs.create.taskLabel' | transloco"
                  aria-required="true"
                  [disabled]="isSubmitting()"
                ></textarea>

                @if (filePreviews().length > 0) {
                  <div class="file-list" data-testid="job-files">
                    @for (file of filePreviews(); track file.id) {
                      <div class="file-item" [class.uploading]="file.uploadStatus === 'uploading'" [class.failed]="file.uploadStatus === 'failed'">
                        @if (file.type === 'image' && file.preview) {
                          <img [src]="file.preview" class="file-thumb" alt="">
                        } @else {
                          <app-icon size="md" class="file-icon">{{ fileService.getFileIcon(file.type) }}</app-icon>
                        }
                        <div class="file-info">
                          <span class="file-name" [title]="file.name">{{ file.name }}</span>
                          @if (file.error) {
                            <span class="file-error">{{ file.error }}</span>
                          } @else {
                            <span class="file-size">{{ file.sizeFormatted }}</span>
                          }
                        </div>
                        @if (file.uploadStatus === 'uploading') {
                          <div class="upload-progress">
                            <div class="progress-bar" [style.width.%]="file.uploadProgress || 0"></div>
                          </div>
                        }
                        @if (file.uploadStatus === 'completed') {
                          <app-icon size="sm" class="status-icon success">check_circle</app-icon>
                        }
                        @if (file.uploadStatus === 'failed') {
                          <app-icon size="sm" class="status-icon error">error</app-icon>
                        }
                        <app-icon-button
                          variant="danger"
                          size="sm"
                          type="button"
                          [ariaLabel]="'jobs.create.removeFile' | transloco"
                          [disabled]="isSubmitting()"
                          (clicked)="removeFile(file.id, $event)"
                        >
                          <app-icon size="sm">close</app-icon>
                        </app-icon-button>
                      </div>
                    }
                  </div>
                }

                @if (startLater(); as start) {
                  <div class="start-later" id="job-start-later">
                    <app-start-time-fields
                      idPrefix="job-start"
                      [start]="start"
                      (startChange)="startLater.set($event)"
                      [disabled]="isSubmitting()"
                    />
                  </div>
                }

                <div class="composer-bar">
                  <button
                    type="button"
                    class="ctrl"
                    data-testid="job-attach"
                    [disabled]="isSubmitting()"
                    [title]="'jobs.create.maxHint' | transloco:{ maxFiles: fileService.getJobUploadMaxFiles(), maxSizeMb: fileService.getJobUploadMaxFileSizeMB() }"
                    [attr.aria-label]="'jobs.create.attach' | transloco"
                    (click)="triggerFileInput()"
                  >
                    <app-icon size="sm" class="ctrl-icon">attach_file</app-icon>
                    <span class="ctrl-label">{{ 'jobs.create.attach' | transloco }}</span>
                  </button>
                  <span class="composer-hint">{{ 'jobs.create.attachHint' | transloco }}</span>
                  <app-button
                    type="button"
                    variant="ghost"
                    size="sm"
                    class="composer-reset"
                    [disabled]="isSubmitting()"
                    (clicked)="resetForm()"
                  >
                    {{ 'jobs.create.reset' | transloco }}
                  </app-button>
                  <button
                    type="button"
                    class="ctrl"
                    data-testid="job-start-later"
                    [class.on]="startLater()"
                    [disabled]="isSubmitting()"
                    [attr.aria-pressed]="startLater() !== null"
                    aria-controls="job-start-later"
                    (click)="toggleStartLater()"
                  >
                    <app-icon size="sm" class="ctrl-icon">schedule</app-icon>
                    <span>{{ 'jobs.startLater.open' | transloco }}</span>
                  </button>
                  <!-- Not disabled while the settings check (tool preview, Expert
                       detail, connector list) loads: a click then waits for it in
                       onSubmit. Disabling here lost the click (zoneless change
                       detection disables the button before mouseup). -->
                  <app-button
                    type="submit"
                    variant="primary"
                    size="sm"
                    data-testid="job-create-submit"
                    [loading]="isSubmitting() || isUploading()"
                    [disabled]="!formData.description.trim() || datasourceLoadError() || !vmSizingValid()"
                  >
                    @if (isUploading()) {
                      {{ 'jobs.create.uploading' | transloco }}
                    } @else if (isSubmitting()) {
                      {{ 'jobs.create.creating' | transloco }}
                    } @else if (startLater()) {
                      {{ 'jobs.startLater.submit' | transloco }}
                    } @else {
                      {{ 'jobs.create.submit' | transloco }}
                    }
                  </app-button>
                </div>
                <input
                  #fileInput
                  type="file"
                  multiple
                  accept=".pdf,.doc,.docx,.txt,.md,.png,.jpg,.jpeg,.gif,.webp,.zip"
                  (change)="onFilesSelected($event)"
                  style="display: none"
                >
              </div>
            </div>

            <!-- Project and priority sit beside autonomy, in the settings
                 groups' own field look so the three line up. [selected] on
                 each option, not [value] on the select: the project list
                 arrives after the selection is known. -->
            @if (projects().length > 0) {
              <div settingsTopAside class="aside-field project-field">
                <label class="aside-label" for="job-project">{{ 'jobs.create.projectLabel' | transloco }}</label>
                <select
                  id="job-project"
                  class="aside-select"
                  data-testid="job-project"
                  [disabled]="isSubmitting()"
                  (change)="onProjectIdChange($any($event.target).value)"
                >
                  <option value="" [selected]="!selectedProjectId()">{{ 'jobs.create.projectNone' | transloco }}</option>
                  @for (proj of projects(); track proj.id) {
                    @let shown = proj.name | projectName: proj.id;
                    <option [value]="proj.id" [selected]="proj.id === selectedProjectId()">
                      {{ shown }}@if (proj.is_default && shown === proj.name) { {{ 'jobs.create.projectPersonal' | transloco }}}@if (proj.status === 'archived') { {{ 'jobs.create.projectArchived' | transloco }}}
                    </option>
                  }
                </select>
                @if (selectedProjectIsArchived()) {
                  <span class="aside-hint error" role="alert">{{ 'jobs.create.projectArchivedWarning' | transloco }}</span>
                } @else {
                  <span class="aside-hint">{{ 'jobs.create.projectHint' | transloco }}</span>
                }
              </div>
            }
            <div settingsTopAside class="aside-field">
              <label class="aside-label" for="job-priority">{{ 'jobs.create.priorityLabel' | transloco }}</label>
              <select
                id="job-priority"
                class="aside-select"
                data-testid="job-priority"
                [disabled]="isSubmitting()"
                (change)="onPriorityChange($any($event.target).value)"
              >
                @for (level of priorityLevels; track level.value) {
                  <option [value]="level.value" [selected]="level.value === selectedPriority()">{{ getPriorityKey(level.value) | transloco }}</option>
                }
              </select>
              <span class="aside-hint">{{ 'jobs.create.priorityHint' | transloco }}</span>
            </div>

            <!-- Expert templates: worker experts by default (expert_type || tags);
                 "Show all experts" lists every role — the server accepts a
                 cross-role pick and resolves it on the worker overlay. -->
            <app-expert-picker
              expertPicker
              hideTag="worker"
              [experts]="experts()"
              [selectedId]="selectedExpert()?.id ?? null"
              [loading]="isLoadingExperts()"
              [disabled]="isSubmitting()"
              [showAll]="showAllExperts()"
              [defaultId]="effectiveDefaultExpertId()"
              [defaultSource]="defaultExpertSource()"
              (picked)="toggleExpert($event)"
              (showAllChange)="setShowAllExperts($event)"
            />

            <app-workspace-picker
              workspacePicker
              role="job"
              labelKey="agentSettings.workspacePicker.templateLabel"
              [projectId]="selectedProjectId()"
              [preview]="toolPreview()?.workspace ?? null"
              [recommendation]="expertDetail()?.workspace_preference?.backend ?? null"
              [recommendedBy]="selectedExpert()?.display_name ?? ''"
              [disabled]="isSubmitting()"
              [choice]="workspaceChoice()"
              (choiceChange)="onWorkspaceChoice($event)"
              [showNetwork]="true"
              [networkPreview]="toolPreview()?.network ?? null"
              [networkTier]="networkTier()"
              (networkTierChange)="onNetworkChoice($event)"
            >
              @if (noShellNoteKey(); as noteKey) {
                <span class="field-warning" data-testid="no-shell-note">{{ noteKey | transloco }}</span>
              }
            </app-workspace-picker>
          </app-agent-settings>

          @if (manifestOpen()) {
            <section class="manifest-view" [attr.aria-label]="'agentSettings.manifest.title' | transloco">
              <span class="manifest-title">{{ 'agentSettings.manifest.jobTitle' | transloco }}</span>
              <pre class="manifest-yaml">{{ manifestText() }}</pre>
            </section>
          }

          <!-- Create and Reset live in the task box at the top; only the
               manifest toggle stays below the settings it describes. -->
          <div class="form-actions">
            <app-button
              type="button"
              variant="ghost"
              class="manifest-toggle"
              (clicked)="toggleManifest()"
            >
              {{ (manifestOpen() ? 'agentSettings.manifest.hide' : 'agentSettings.manifest.show') | transloco }}
            </app-button>
          </div>
        </form>
      </div>
    </div>
  `,
  styles: [
    `
      :host {
        display: block;
        height: 100%;
        overflow: hidden;
      }

      .task-fields {
        display: flex;
        flex-direction: column;
        gap: 4px;
      }

      .job-create-container {
        display: flex;
        flex-direction: column;
        height: 100%;
        background: var(--panel-bg, var(--panel-bg));
      }

      /* Header */
      .header-bar {
        display: flex;
        align-items: center;
        gap: 12px;
        padding: 10px 12px;
        background: var(--panel-header-bg);
        border-bottom: 1px solid var(--border-color, var(--surface-0));
        flex-shrink: 0;
      }

      .back-btn {
        margin-left: auto;
      }

      .title {
        font-weight: 600;
        color: var(--text-primary, var(--text-primary));
      }

      /* Form Container */
      .form-container {
        flex: 1;
        overflow: auto;
        padding: 16px;
        container-type: inline-size;
      }

      .manifest-view {
        display: flex;
        flex-direction: column;
        gap: 6px;
        margin-top: 12px;
        padding: 12px 14px;
        border-radius: var(--radius-surface);
        background: var(--surface-0);
        border: 1px solid var(--border-hairline);
      }

      .manifest-title {
        font-size: 12px;
        font-weight: 600;
        color: var(--text-secondary);
      }

      .manifest-yaml {
        margin: 0;
        max-height: 28rem;
        overflow: auto;
        font-family: 'JetBrains Mono', monospace;
        font-size: 12px;
        line-height: 1.55;
        color: var(--text-primary);
        white-space: pre;
      }

      .manifest-toggle {
        margin-right: auto;
      }

      .form-container > form,
      .form-container > .error-message {
        max-width: 52rem;
        margin-left: auto;
        margin-right: auto;
      }

      /* Messages */
      .error-message {
        display: flex;
        align-items: center;
        justify-content: space-between;
        padding: 10px 14px;
        border-radius: var(--radius-control);
        margin-bottom: 16px;
        font-size: 13px;
      }

      .error-message {
        background: var(--danger-tint);
        border: 1px solid var(--danger-tint);
        color: var(--danger);
      }

      /* Form Groups */
      .form-group {
        margin-bottom: 16px;
      }

      .form-label {
        display: block;
        margin-bottom: 6px;
        font-size: 12px;
        font-weight: 500;
        color: var(--text-primary, var(--text-primary));
      }

      .required {
        color: var(--danger);
      }

      .instructions-actions {
        display: flex;
        gap: 8px;
        margin-top: 4px;
      }

      .btn-text {
        padding: 2px 8px;
        border: none;
        border-radius: var(--radius-control);
        background: transparent;
        color: var(--text-muted);
        font-size: 11px;
        cursor: pointer;
        transition: all 0.15s ease;
      }

      .btn-text:hover:not(:disabled) {
        color: var(--accent-color, var(--accent-color));
        background: color-mix(in srgb, var(--accent-color) 20%, transparent);
      }

      .btn-text:disabled {
        opacity: 0.5;
        cursor: not-allowed;
      }

      .inline-spinner {
        display: inline-block;
        vertical-align: middle;
        margin-left: 6px;
      }

      /* Model preset chips */
      .preset-chips {
        display: flex;
        flex-wrap: wrap;
        gap: 8px;
      }

      .preset-chip {
        padding: 6px 14px;
        border: 1px solid var(--border-color, var(--surface-1));
        border-radius: var(--radius-pill);
        background: var(--surface-0, var(--surface-0));
        color: var(--text-secondary, var(--text-secondary));
        font-size: 12px;
        font-family: inherit;
        cursor: pointer;
        transition: all 0.15s ease;
      }

      .preset-chip:hover:not(:disabled) {
        border-color: var(--accent-color, var(--accent-color));
        color: var(--text-primary, var(--text-primary));
      }

      .preset-chip.active {
        border-color: var(--accent-color, var(--accent-color));
        background: color-mix(in srgb, var(--accent-color) 20%, transparent);
        color: var(--accent-color, var(--accent-color));
      }

      .preset-chip:disabled {
        opacity: 0.5;
        cursor: not-allowed;
      }

      /* Slider */
      .slider-row {
        display: flex;
        align-items: center;
        gap: 10px;
      }

      .slider-label {
        font-size: 11px;
        color: var(--text-muted);
        min-width: 14px;
        text-align: center;
      }

      .form-range {
        flex: 1;
        height: 4px;
        -webkit-appearance: none;
        appearance: none;
        background: var(--border-color, var(--surface-1));
        border-radius: var(--radius-pill);
        outline: none;
      }

      .form-range::-webkit-slider-thumb {
        -webkit-appearance: none;
        width: 16px;
        height: 16px;
        border-radius: 50%;
        background: var(--accent-color, var(--accent-color));
        cursor: pointer;
      }

      .form-range::-moz-range-thumb {
        width: 16px;
        height: 16px;
        border-radius: 50%;
        background: var(--accent-color, var(--accent-color));
        cursor: pointer;
        border: none;
      }

      .form-range:disabled {
        opacity: 0.5;
      }

      /* Phase cards */
      .phase-cards {
        display: grid;
        grid-template-columns: 1fr 1fr;
        gap: 12px;
        margin-bottom: 16px;
      }

      @container (max-width: 600px) {
        .phase-cards {
          grid-template-columns: 1fr;
        }
      }

      .phase-card {
        border: 1px solid var(--border-color, var(--surface-1));
        border-radius: var(--radius-surface);
        background: var(--surface-0, var(--surface-0));
        padding: 14px;
        min-width: 0;
      }

      .phase-card-header {
        display: flex;
        align-items: center;
        gap: 6px;
        font-size: 12px;
        font-weight: 600;
        color: var(--accent-color, var(--accent-color));
        margin-bottom: 12px;
      }

      .form-group.compact {
        margin-bottom: 12px;
      }

      .multimodal-toggle {
        display: flex;
        align-items: center;
        gap: 8px;
        font-size: 12px;
        color: var(--text-secondary, var(--text-secondary));
        cursor: pointer;
        padding: 4px 0;
      }

      .multimodal-toggle input[type="checkbox"] {
        margin: 0;
        accent-color: var(--accent-color, var(--accent-color));
      }

      .memory-toggle {
        display: flex;
        align-items: center;
        gap: 8px;
        font-size: 13px;
        color: var(--text, var(--text-primary));
        cursor: pointer;
      }

      .memory-toggle input[type="checkbox"] {
        margin: 0;
        accent-color: var(--accent-color, var(--accent-color));
      }

      .subjob-detail {
        display: flex;
        align-items: center;
        gap: 8px;
        margin-top: 6px;
        margin-left: 24px;
      }

      .compact-label {
        margin-bottom: 0 !important;
        white-space: nowrap;
      }

      .compact-select {
        width: auto;
        min-width: 140px;
        padding: 6px 28px 6px 10px !important;
        font-size: 12px;
      }

      /* Select dropdown */
      select.form-input {
        cursor: pointer;
        -webkit-appearance: none;
        appearance: none;
        background-image: url("data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' width='12' height='12' viewBox='0 0 12 12'%3E%3Cpath fill='%236c7086' d='M6 8L1 3h10z'/%3E%3C/svg%3E");
        background-repeat: no-repeat;
        background-position: right 12px center;
        padding-right: 32px;
      }

      /* Tool toggles */
      .tool-toggles {
        display: flex;
        flex-direction: column;
        gap: 6px;
      }

      .tool-toggle {
        display: flex;
        align-items: center;
        gap: 10px;
        padding: 8px 10px;
        border: 1px solid var(--border-color, var(--surface-1));
        border-radius: var(--radius-control);
        background: var(--surface-0, var(--surface-0));
        cursor: pointer;
        transition: all 0.15s ease;
      }

      .tool-toggle:hover:not(.disabled) {
        border-color: var(--accent-color, var(--accent-color));
        background: color-mix(in srgb, var(--accent-color) 20%, transparent);
      }

      .tool-toggle.disabled {
        opacity: 0.6;
        cursor: not-allowed;
      }

      .tool-toggle input[type="checkbox"] {
        margin: 0;
        accent-color: var(--accent-color, var(--accent-color));
      }

      .tool-toggle-info {
        flex: 1;
        min-width: 0;
      }

      .tool-toggle-name {
        display: block;
        font-size: 12px;
        font-weight: 500;
        color: var(--text-primary, var(--text-primary));
      }

      .tool-toggle-desc {
        display: block;
        font-size: 11px;
        color: var(--text-muted);
      }

      .field-hint {
        display: block;
        margin-top: 4px;
        font-size: 11px;
        color: var(--text-muted);
      }

      .form-label-row {
        display: flex;
        align-items: center;
        justify-content: space-between;
        gap: 12px;
        flex-wrap: wrap;
      }

      .form-label-row .form-label {
        margin-bottom: 0;
      }

      .field-error {
        display: block;
        margin-top: 4px;
        font-size: 11px;
        color: var(--danger);
      }

      .field-warning {
        display: block;
        margin-top: 4px;
        font-size: 11px;
        color: var(--ctp-yellow, var(--warning));
      }

      /* The task box: text, attached files, and the bar that creates the
         job. Its look follows the session composer. */
      .composer {
        background: var(--surface-0);
        border: 1px solid var(--border-color, var(--surface-1));
        border-radius: var(--radius-surface);
        overflow: hidden;
        transition: outline-color 0.15s ease, border-color 0.15s ease;
      }

      .composer:focus-within {
        outline: 2px solid var(--accent-color);
        outline-offset: 1px;
        border-color: var(--accent-color);
      }

      .composer.dragover {
        border-color: var(--accent-color);
        background: color-mix(in srgb, var(--accent-color) 12%, var(--surface-0));
      }

      .composer.disabled {
        opacity: 0.6;
      }

      .composer-input {
        display: block;
        width: 100%;
        min-height: 112px;
        max-height: min(50vh, 420px);
        padding: 14px 16px;
        background: transparent;
        border: 0;
        outline: 0;
        color: var(--text-primary);
        font-family: inherit;
        font-size: 14px;
        line-height: 1.55;
        resize: none;
        overflow-y: auto;
      }

      .composer-input:focus,
      .composer-input:focus-visible {
        outline: none;
        box-shadow: none;
      }

      .composer-input:disabled {
        cursor: not-allowed;
      }

      .composer-input::placeholder {
        color: var(--text-muted);
      }

      .composer-bar {
        display: flex;
        flex-wrap: wrap;
        align-items: center;
        gap: 8px;
        padding: 8px 10px;
        border-top: 1px solid var(--border-color, var(--surface-1));
        background: var(--panel-bg);
      }

      .start-later {
        padding: 12px;
        border-top: 1px solid var(--border-color, var(--surface-1));
        background: var(--panel-bg);
      }

      .composer-hint {
        font-size: 11px;
        color: var(--text-muted);
        white-space: nowrap;
        overflow: hidden;
        text-overflow: ellipsis;
        flex: 1 1 0;
        min-width: 0;
      }

      .ctrl {
        display: inline-flex;
        align-items: center;
        gap: 6px;
        height: 28px;
        padding: 0 10px;
        flex-shrink: 0;
        background: transparent;
        border: 1px solid transparent;
        border-radius: var(--radius-control);
        color: var(--text-secondary);
        font-family: inherit;
        font-size: 12px;
        font-weight: 500;
        cursor: pointer;
        transition: background 0.15s ease, color 0.15s ease;
      }

      .ctrl:hover:not(:disabled) {
        background: var(--hover, color-mix(in srgb, var(--text-primary) 6%, transparent));
        color: var(--text-primary);
      }

      .ctrl:focus-visible {
        outline: none;
        box-shadow: 0 0 0 3px var(--ring);
      }

      .ctrl.on {
        color: var(--accent-color);
        background: color-mix(in srgb, var(--accent-color) 14%, transparent);
      }

      .ctrl:disabled {
        cursor: not-allowed;
        opacity: 0.5;
      }

      /* Attached files, as chips between the text and the bar */
      .file-list {
        display: flex;
        flex-wrap: wrap;
        gap: 8px;
        padding: 0 12px 12px;
      }

      .file-item {
        display: inline-flex;
        align-items: center;
        gap: 8px;
        max-width: 280px;
        padding: 4px 4px 4px 8px;
        background: var(--panel-bg);
        border-radius: var(--radius-control);
        border: 1px solid var(--border-color, var(--surface-1));
      }

      .file-item.uploading {
        border-color: var(--ctp-yellow, var(--warning));
      }

      .file-item.failed {
        border-color: var(--danger);
      }

      .file-thumb {
        width: 28px;
        height: 28px;
        object-fit: cover;
        border-radius: var(--radius-tag);
      }

      .file-icon {
        color: var(--text-muted);
        flex-shrink: 0;
      }

      .file-info {
        flex: 1;
        min-width: 0;
        display: flex;
        flex-direction: column;
      }

      .file-name {
        font-size: 12px;
        color: var(--text-primary);
        white-space: nowrap;
        overflow: hidden;
        text-overflow: ellipsis;
      }

      .file-size {
        font-size: 10px;
        color: var(--text-muted);
      }

      .file-error {
        font-size: 10px;
        color: var(--danger);
      }

      .upload-progress {
        width: 40px;
        height: 4px;
        flex-shrink: 0;
        background: var(--border-color, var(--surface-0));
        border-radius: var(--radius-pill);
        overflow: hidden;
      }

      .progress-bar {
        height: 100%;
        background: var(--ctp-yellow, var(--warning));
        transition: width 0.2s ease;
      }

      .status-icon {
        flex-shrink: 0;
      }

      .status-icon.success {
        color: var(--success);
      }

      .status-icon.error {
        color: var(--danger);
      }

      /* Project and priority, beside autonomy. These mirror the settings
         groups' .field-row (execution-group.component.ts) so the three fields
         of the row share one label, control and hint size; the transparent
         left border is that row's "changed" marker, kept for the alignment. */
      .aside-field {
        /* The row's own sizing rule (.es-row > *) is scoped to the settings
           component and never matches content projected from this page. */
        flex: 1 1 14rem;
        min-width: 0;
        margin-bottom: 12px;
        padding-left: 8px;
        border-left: 2px solid transparent;
      }

      .aside-field.project-field {
        order: -1;
      }

      .aside-label {
        display: block;
        margin-bottom: 4px;
        font-size: 12px;
        font-weight: 500;
        color: var(--text-primary);
      }

      .aside-select {
        display: block;
        width: 100%;
        padding: 7px 10px;
        border: 1px solid var(--border-color, var(--surface-1));
        border-radius: var(--radius-control);
        background: var(--surface-0);
        color: var(--text-primary);
        font-family: inherit;
        font-size: 13px;
      }

      .aside-select:focus {
        outline: none;
        border-color: var(--accent-color);
      }

      .aside-select:disabled {
        opacity: 0.6;
        cursor: not-allowed;
      }

      .aside-hint {
        display: block;
        margin-top: 2px;
        font-size: 11px;
        color: var(--text-muted);
      }

      .aside-hint.error {
        color: var(--danger);
      }

      /* Advanced Section */
      .toggle-advanced {
        display: flex;
        align-items: center;
        justify-content: center;
        gap: 6px;
        width: 100%;
        padding: 10px;
        margin-bottom: 16px;
        border: 1px dashed var(--border-color, var(--surface-1));
        border-radius: var(--radius-control);
        background: transparent;
        color: var(--text-muted);
        font-size: 12px;
        cursor: pointer;
        transition: all 0.15s ease;
      }

      .toggle-advanced:hover:not(:disabled) {
        border-color: var(--accent-color, var(--accent-color));
        color: var(--accent-color, var(--accent-color));
      }

      .toggle-advanced:disabled {
        opacity: 0.6;
        cursor: not-allowed;
      }

      .advanced-section {
        padding: 16px;
        margin-bottom: 16px;
        background: rgba(0, 0, 0, 0.2);
        border-radius: var(--radius-surface);
        border: 1px solid var(--border-color, var(--surface-0));
      }

      /* Datasource Picker */
      .ds-loading,
      .ds-empty {
        display: flex;
        align-items: center;
        gap: 8px;
        padding: 12px;
        color: var(--text-muted);
        font-size: 12px;
      }

      .ds-picker {
        display: flex;
        flex-direction: column;
        gap: 6px;
      }

      .ds-option {
        display: flex;
        align-items: center;
        gap: 10px;
        padding: 10px 12px;
        border: 1px solid var(--border-color, var(--surface-1));
        border-radius: var(--radius-control);
        background: var(--surface-0, var(--surface-0));
        cursor: pointer;
        transition: all 0.15s ease;
      }

      .ds-option:hover {
        border-color: var(--accent-color, var(--accent-color));
        background: color-mix(in srgb, var(--accent-color) 20%, transparent);
      }

      .ds-option.selected {
        border-color: var(--accent-color, var(--accent-color));
        background: color-mix(in srgb, var(--accent-color) 20%, transparent);
      }

      .ds-option input[type="checkbox"] {
        margin: 0;
        accent-color: var(--accent-color, var(--accent-color));
      }


      .ds-info {
        flex: 1;
        min-width: 0;
      }

      .ds-name {
        display: block;
        font-size: 13px;
        font-weight: 500;
        color: var(--text-primary, var(--text-primary));
      }

      .ds-desc {
        display: block;
        font-size: 11px;
        color: var(--text-muted);
        white-space: nowrap;
        overflow: hidden;
        text-overflow: ellipsis;
      }

      .ds-ro-badge {
        padding: 2px 6px;
        border-radius: var(--radius-tag);
        font-size: 10px;
        font-weight: 600;
        background: var(--info-tint);
        color: var(--info);
      }

      /* Below the settings: only the manifest toggle */
      .form-actions {
        display: flex;
        justify-content: flex-start;
        margin-top: 12px;
      }

      /* A phone-wide form keeps the bar to Attach and Create: the labels are
         long in German, and a clipped Create button is worse than no Reset. */
      @container (max-width: 480px) {
        .composer-hint,
        .ctrl-label,
        app-button.composer-reset {
          display: none;
        }

        .ctrl:first-child {
          margin-right: auto;
        }
      }

      /* Narrow panel responsive overrides */
      @container (max-width: 360px) {
        .form-container {
          padding: 10px;
        }

        .advanced-section {
          padding: 10px;
        }

        .tool-toggle {
          padding: 6px 8px;
        }

        .slider-row {
          gap: 6px;
        }

      }
    `,
  ],
})
export class JobCreateComponent implements OnInit, AfterViewInit {
  private readonly api = inject(ApiService);
  readonly capabilities = inject(CapabilitiesService);
  private readonly route = inject(ActivatedRoute);
  private readonly router = inject(Router);
  private readonly userService = inject(UserService);
  private readonly sessions = inject(SessionListService);
  /** The user's own sessions, read with the projects: the last one's project is the default. */
  private recentSessions: Thread[] = [];
  private readonly errors = inject(ErrorMessageService);
  private readonly modelService = inject(ModelService);
  readonly fileService = inject(FileHandlingService);
  readonly artifacts = inject(JobArtifactService);
  private readonly injector = inject(Injector);
  private readonly scheduled = inject(ScheduledJobsService);
  private readonly settingsService = inject(SettingsService);
  private readonly viewport = inject(ViewportService);

  @ViewChild('fileInput') fileInput!: ElementRef<HTMLInputElement>;
  @ViewChild('taskInput') taskInput?: ElementRef<HTMLTextAreaElement>;
  @ViewChild(AgentSettingsComponent) agentSettings!: AgentSettingsComponent;
  @ViewChild(WorkspacePickerComponent) picker?: WorkspacePickerComponent;

  constructor() {
    // Mirror artifact form-state (expert prefill / user edits) into the
    // settings component. The description effect below also writes back
    // formData.description, so it is load-bearing for the manual form.
    effect(() => {
      const instructions = this.artifacts.instructions();
      if (instructions !== null) {
        this.agentSettings?.instructionsTab?.setContent(instructions);
      }
    });
    effect(() => {
      const description = this.artifacts.description();
      if (description !== null && description !== this.formData.description) {
        this.formData.description = description;
      }
    });
    effect(() => {
      const config = this.artifacts.config();
      if (config && this.agentSettings) {
        this.agentSettings.prefillFromConfig(config);
      }
    });
    effect(() => {
      const userId = this.userService.currentUserId();
      // Untracked: a list answering synchronously (a cached or test
      // observable) must not make this effect track the selection it sets,
      // or every later pick would reload the list and reset the selection.
      if (userId) untracked(() => this.loadProjects(userId));
    });
    // The model list holds what this user may use in the job's project, so
    // it follows the selected project however it was set: a pick, the
    // preselected default project or a deep link. ModelService drops an
    // answer for a scope that is no longer asked for.
    effect(() => {
      const projectId = this.selectedProjectId();
      untracked(() => this.modelService.load(projectId));
    });
  }

  readonly isSubmitting = signal(false);
  readonly isUploading = signal(false);
  readonly isDragOver = signal(false);
  readonly errorMessage = signal<string | null>(null);
  /** Create gave up waiting for the settings check (see onSubmit). */
  readonly settingsStillLoading = signal(false);
  /** Create was asked for while a new memory was named and not made. */
  readonly memoryUnfinished = signal(false);
  readonly filePreviews = signal<FilePreview[]>([]);

  readonly experts = signal<Expert[]>([]);
  /** "Show all experts": drop the worker role filter (U1 — every expert stays
   *  usable in every role; the picker's role is pre-selected, not enforced). */
  readonly showAllExperts = signal(false);
  readonly selectedExpert = signal<Expert | null>(null);
  readonly effectiveDefaultExpertId = signal<string | null>(null);
  /** Where the effective default came from — labels its card. Unlike
   *  `selectedExpertSource` it does not flip to `explicit` on a pick. */
  readonly defaultExpertSource = signal<'project' | 'user' | 'application' | 'explicit' | null>(null);
  readonly selectedExpertSource = signal<'project' | 'user' | 'application' | 'explicit' | null>(null);
  private expertSelectionTouched = false;
  private defaultRequestSerial = 0;
  readonly isLoadingExperts = signal(false);
  readonly expertDetail = signal<ExpertDetail | null>(null);
  /** The selected Expert's authored content — what a changed template's
   *  inline copy is built from. Null while loading, or when it cannot be read
   *  (the form then sends selector + overrides, as before). */
  readonly expertTemplate = signal<ExpertTemplateSource | null>(null);
  readonly startingInference = computed(() => templateInference(this.expertTemplate()));
  readonly manifestOpen = signal(false);
  readonly manifestText = signal('');
  readonly isLoadingExpertDetail = signal(false);

  readonly selectedPriority = signal<number>(5);
  readonly priorityLevels = PRIORITY_LEVELS;

  getPriorityKey(value: number): string {
    if (value === 0) return 'jobs.create.priorityLow';
    if (value === 10) return 'jobs.create.priorityHigh';
    return 'jobs.create.priorityNormal';
  }

  onPriorityChange(value: unknown): void {
    if (value == null || value === '') return;
    const num = typeof value === 'number' ? value : parseInt(String(value), 10);
    if (!Number.isNaN(num)) {
      this.selectedPriority.set(num);
    }
    this.refreshManifest();
  }

  onProjectIdChange(value: string | null): void {
    this.selectedProjectId.set(value && value !== '' ? value : null);
    // Refresh eligible datasources for the newly selected project.
    this.loadDatasources();
    this.loadEffectiveDefault();
    // The project is a grant scope, so it can change what the answer says.
    this.loadToolPreview();
    this.refreshManifest();
  }

  readonly projects = signal<Project[]>([]);
  readonly selectedProjectId = signal<string | null>(null);

  /** A project reachable only through a `?project=` deep link can be archived;
   *  the form says so instead of pretending the job will be accepted. */
  readonly selectedProjectIsArchived = computed(() => {
    const pid = this.selectedProjectId();
    if (!pid) return false;
    return this.projects().find((p) => p.id === pid)?.status === 'archived';
  });

  readonly availableDatasources = signal<EligibleDatasource[]>([]);
  readonly isLoadingDatasources = signal(false);
  readonly datasourceLoadError = signal(false);
  readonly datasourceContextKey = computed(() =>
    this.selectedProjectId() ? `project:${this.selectedProjectId()}` : 'standalone',
  );
  private datasourceRequestSerial = 0;

  readonly frameworkDefaults = signal<Record<string, unknown> | null>(null);
  readonly frameworkSettingsMatrix = signal<Record<string, Record<string, unknown>>>({});
  /** Write vocabulary for categories that refuse `true` — `shell` is the only
   *  one today. Registry-derived and identical on every expert detail, so the
   *  worker_base fetch is a fine source when no expert is selected. Without it
   *  the Shell tick emits `true` and 400s on a rule the form cannot satisfy. */
  readonly frameworkEnumerateOnly = signal<Record<string, string[]> | null>(null);
  // Server-resolved effective models for worker_base — the fallback floor used
  // underneath the selected expert, so the model picker's "Default" option
  // shows the resolved chat pin instead of the config-literal placeholder.
  readonly frameworkEffectiveModels = signal<EffectiveModels | null>(null);
  readonly resolvedEffectiveModels = computed(() =>
    resolveEffectiveModels(this.expertDetail()?.effective_models, this.frameworkEffectiveModels()),
  );
  readonly projectHasSharedMemory = computed(() => {
    const pid = this.selectedProjectId();
    if (!pid) return false;
    const proj = this.projects().find((p) => p.id === pid);
    if (!proj) return false;
    const override = proj.default_config_override as Record<string, any> | null;
    const val = override?.['memory']?.['project_scoped'];
    if (typeof val === 'boolean') return val;
    const defaults = this.frameworkDefaults();
    const defaultVal = (defaults?.['memory'] as any)?.['project_scoped'];
    return typeof defaultVal === 'boolean' ? defaultVal : true;
  });

  private uploadId: string | null = null;
  formData: JobCreateRequest = { description: '' };

  /** When the job starts; null = as soon as it is created. */
  readonly startLater = signal<StartTime | null>(null);

  /** Opens on the next full hour of the person's own zone, or closes again. */
  toggleStartLater(): void {
    const timezone = this.settingsService.timezone();
    this.startLater.set(this.startLater() ? null : {start_at: nextFullHour(timezone), timezone});
  }

  ngAfterViewInit(): void {
    // The page has one thing to type into. On a phone, focusing it would open
    // the keyboard over the form before the user has seen it.
    if (!this.viewport.isMobile()) this.taskInput?.nativeElement.focus();
  }

  ngOnInit(): void {
    this.loadExperts();
    this.loadDatasources();
    // accountDefaults: resolve against the same layers the dispatcher will —
    // the account model floor sits above worker_base and below the expert.
    this.api.getExpertDetail('worker_base', {accountDefaults: true}).subscribe((d) => {
      if (d?.config) this.frameworkDefaults.set(d.config);
      if (d?.settings_matrix) this.frameworkSettingsMatrix.set(d.settings_matrix);
      if (d?.effective_models) this.frameworkEffectiveModels.set(d.effective_models);
      if (d?.enumerate_only) this.frameworkEnumerateOnly.set(d.enumerate_only);
    });
    // The bare-worker_base prediction, so the pane is honest before the user
    // picks anything. The expert and project hooks refine it from there.
    this.loadToolPreview();
  }

  private loadExperts(): void {
    this.loadExpertList();
    this.loadEffectiveDefault();
  }

  /** The picker's rows: worker experts (`expert_type || tags`), or every
   *  expert when "Show all experts" is on. */
  private loadExpertList(): void {
    this.isLoadingExperts.set(true);
    this.api.getExperts('worker', {showAll: this.showAllExperts()}).subscribe({
      next: (experts) => {
        this.experts.set(experts);
        this.applyEffectiveDefault();
        this.isLoadingExperts.set(false);
      },
      error: () => { this.isLoadingExperts.set(false); },
    });
  }

  setShowAllExperts(value: boolean): void {
    if (value === this.showAllExperts()) return;
    this.showAllExperts.set(value);
    this.loadExpertList();
  }

  /** Tags worth showing on a card: everything but this picker's own role —
   *  every worker expert carries `worker` since U1, which would just be noise
   *  here, while another role's tag (visible under "Show all") is the one
   *  thing that tells the two apart. */
  pickerTags(expert: Expert): string[] {
    return (expert.tags ?? []).filter((t) => t !== 'worker');
  }

  private loadEffectiveDefault(): void {
    if (this.expertSelectionTouched) return;
    const serial = ++this.defaultRequestSerial;
    this.api.getExpertDefaults(this.selectedProjectId()).subscribe((response: ExpertDefaultsResponse | null) => {
      if (serial !== this.defaultRequestSerial || this.expertSelectionTouched) return;
      this.effectiveDefaultExpertId.set(response?.defaults?.worker?.effective?.id ?? null);
      this.selectedExpertSource.set(response?.defaults?.worker?.source ?? null);
      this.defaultExpertSource.set(response?.defaults?.worker?.source ?? null);
      this.applyEffectiveDefault();
    });
  }

  private applyEffectiveDefault(): void {
    if (this.expertSelectionTouched) return;
    const id = this.effectiveDefaultExpertId();
    const expert = id ? this.experts().find(item => item.id === id) : undefined;
    if (expert && this.selectedExpert()?.id !== expert.id) {
      this.selectedExpert.set(expert);
      this.fetchExpertDetail(expert.id);
      this.loadToolPreview();
    }
  }

  toggleExpert(expert: Expert): void {
    this.expertSelectionTouched = true;
    this.selectedExpertSource.set('explicit');
    if (this.selectedExpert()?.id === expert.id) return;
    this.selectedExpert.set(expert);
    this.fetchExpertDetail(expert.id);
    this.loadToolPreview();
  }

  /** The server's answer for "what would a job created like this bind?".
   *
   *  Null until the first answer lands, and null again on failure — the tools
   *  group renders its static list in that case, labelled, rather than an empty
   *  pane. `readsResolvedToolset` is what tells it a read was attempted.
   */
  readonly toolPreview = signal<SessionToolGroupsResponse | null>(null);
  readonly workspaceConfig = computed(() => workspacePreviewConfig(
    this.expertDetail()?.config ?? this.frameworkDefaults() ?? {}, this.toolPreview()?.workspace,
  ));
  readonly workspaceChoice = signal<WorkspaceChoice>({kind: 'default'});
  readonly pickerBackend = computed(() => choiceBackend(this.workspaceChoice(), this.toolPreview()?.workspace));
  /** The job's Network; null (the default) sends no `network_tier`, so the
   *  project's default, then the installation's, decides. */
  readonly networkTier = signal<NetworkTier | null>(null);

  /** Why a hand-picked container/VM workspace can't run commands for this Expert, or null.
   *  A note only: it never blocks submit. Default is skipped on purpose (Helm makes most
   *  installations' default Job workspace a container, so it would show on every Job).
   *
   *  While a preview (or the Expert detail that triggers one) is loading, the preview still
   *  holds the previous answer, so the note keeps the value it had until the new answer
   *  lands. Hiding it instead moved Create, which sits below it, between mousedown and
   *  mouseup, and the click was lost. */
  readonly noShellNoteKey = linkedSignal<{loading: boolean; key: string | null}, string | null>({
    source: () => ({
      loading: this.loadingWorkspacePreview() || this.isLoadingExpertDetail(),
      key: this.currentNoShellNoteKey(),
    }),
    computation: ({loading, key}, previous) => (loading ? previous?.value ?? null : key),
  });

  private readonly currentNoShellNoteKey = computed<string | null>(() => {
    const kind = this.workspaceChoice().kind;
    if (kind !== 'ref' && kind !== 'inline') return null;
    const backend = this.pickerBackend();
    if (backend !== 'sandbox' && backend !== 'vm') return null;
    const shell = this.toolPreview()?.categories?.['shell'];
    // 'request': the user switched Shell off themselves, so it isn't a property of the Expert.
    if (!shell || shell.state === 'on' || shell.decided_by === 'request') return null;
    return hasGrant(this.capabilities.grants() ?? null, 'shell_tools')
      ? 'jobs.create.noShellNoteGranted'
      : 'jobs.create.noShellNoteNoGrant';
  });

  onWorkspaceChoice(choice: WorkspaceChoice): void {
    this.workspaceChoice.set(choice);
    this.loadToolPreview();
    this.refreshManifest();
  }

  /** The Network changes nothing the preview predicts, so it starts none. */
  onNetworkChoice(tier: NetworkTier | null): void {
    this.networkTier.set(tier);
    this.refreshManifest();
  }

  private toolPreviewSerial = 0;
  private expertDetailSerial = 0;
  readonly loadingWorkspacePreview = signal(false);
  // The latest of each load the request depends on, for a Create that waits.
  private readonly previewLoad = new LatestLoad();
  private readonly expertDetailLoad = new LatestLoad();
  private readonly datasourceLoad = new LatestLoad();

  /** Ask the server what this job's toolset would be.
   *
   *  Sends `expert_type: 'worker'`: without it the endpoint answers for a
   *  SESSION (session_base, session code floors), which is a different toolset —
   *  60 tools vs 64 on the shipped bases — and predicting the wrong one on the
   *  job form is the defect this whole series exists to remove, at a new seam.
   *
   *  Routed exactly as `createJob` routes the expert, for the same reason the
   *  session form does it: a preview that resolved a different expert layer from
   *  the create it previews would be worse than no preview.
   *
   *  Serial-guarded so a slow answer for an expert the user has already switched
   *  away from cannot paint over the current one.
   */
  loadToolPreview(): void {
    const serial = ++this.toolPreviewSerial;
    const done = this.previewLoad.start();
    this.loadingWorkspacePreview.set(true);
    const expert = this.selectedExpert();
    const isDbExpert =
      !!expert &&
      !['default', 'defaults', 'worker_base'].includes(expert.id) &&
      (expert.storage_kind === 'db' ||
        ['user', 'global', 'managed'].includes(expert.source ?? ''));
    const isBundled =
      !!expert && !isDbExpert && !['default', 'defaults', 'worker_base'].includes(expert.id);

    this.api
      .previewToolGroups({
      config_override: this.agentSettings?.getOverrides() ?? {},
        ...choiceRequestFields(this.workspaceChoice()),
        expert_type: 'worker',
        config_name: isBundled ? expert!.id : null,
        expert_id: isDbExpert ? expert!.id : null,
        project_id: this.selectedProjectId() ?? null,
      })
      .subscribe((preview) => {
        if (serial !== this.toolPreviewSerial) return;
        this.loadingWorkspacePreview.set(false);
      this.toolPreview.set(preview);
        const categories = preview?.categories;
        if (categories && !this.agentSettings?.hasToolEdits()) {
          this.agentSettings?.prefillFromResolvedToolset(categories);
        }
        done();
      });
  }

  private fetchExpertDetail(expertId: string): void {
    const serial = ++this.expertDetailSerial;
    this.expertDetail.set(null);
    this.expertTemplate.set(null);
    const selected = this.selectedExpert();
    this.api.getExpertTemplate(selected?.id === expertId ? selected : {id: expertId}).subscribe((template) => {
      if (serial === this.expertDetailSerial) this.expertTemplate.set(template);
    });
    const done = this.expertDetailLoad.start();
    this.isLoadingExpertDetail.set(true);
    this.api.getExpertDetail(expertId, {accountDefaults: true, role: "worker"}).subscribe({
      next: (detail) => {
        if (serial !== this.expertDetailSerial) return;
        this.expertDetail.set(detail);
        if (detail?.instructions) {
          this.agentSettings?.instructionsTab?.setFromExpert(detail.instructions);
          this.artifacts.instructions.set(detail.instructions);
        }
        if (detail?.config) {
          this.agentSettings?.prefillFromConfig(detail.config);
        }
        this.isLoadingExpertDetail.set(false);
        this.loadToolPreview();
        done();
      },
      error: () => {
        if (serial !== this.expertDetailSerial) return;
        this.isLoadingExpertDetail.set(false);
        done();
      },
    });
  }

  // The task fields feed the request but not the tool preview, so their edits
  // refresh an open manifest view and start no preview. (They used to reach
  // onSettingsChange() through the native `change` event bubbling out of the
  // settings host, which also lost the first click on Create.)
  onDescriptionEdit(value: string): void {
    // Written here too, not only through the artifact effect: the manifest is
    // rebuilt right away, and an emptied field must read as empty.
    this.formData.description = value;
    this.artifacts.description.set(value || null);
    this.refreshManifest();
  }

  onTaskInput(event: Event): void {
    const el = event.target as HTMLTextAreaElement;
    this.onDescriptionEdit(el.value);
    this.growTaskInput(el);
  }

  /** The box grows with the text up to its CSS max-height, then scrolls. */
  private growTaskInput(el: HTMLTextAreaElement): void {
    el.style.height = 'auto';
    el.style.height = `${el.scrollHeight}px`;
  }

  /** Ctrl/Cmd+Enter in the task box creates the job; plain Enter stays a newline. */
  submitFromKeyboard(event: Event): void {
    event.preventDefault();
    void this.onSubmit();
  }

  onInstructionsChange(value: string | null): void {
    this.artifacts.instructions.set(value);
    this.refreshManifest();
  }

  /** Enter in a one-line field submits its form (HTML implicit submission).
   *  None of the settings fields is the job's last step, so Enter there does
   *  nothing; textareas are not INPUTs and keep their newline. */
  blockImplicitSubmit(event: Event): void {
    if ((event.target as HTMLElement | null)?.tagName === 'INPUT') event.preventDefault();
  }

  loadDatasources(): void {
    const serial = ++this.datasourceRequestSerial;
    const done = this.datasourceLoad.start();
    this.isLoadingDatasources.set(true);
    this.datasourceLoadError.set(false);
    // The server applies execution authorization and scope for this exact
    // project, then marks owner-specific defaults. Re-fetch on context change.
    // Only what a job can attach: a project's cloud folder mounts in
    // sessions, never in a job.
    const pid = this.selectedProjectId();
    this.api.getEligibleDatasources(pid ? [pid] : [], 'job').subscribe({
      next: (datasources) => {
        if (serial !== this.datasourceRequestSerial) return;
        this.availableDatasources.set(datasources);
        this.isLoadingDatasources.set(false);
        done();
      },
      error: () => {
        if (serial !== this.datasourceRequestSerial) return;
        // Keep the last authorized page visible for context and retry. The
        // picker disables edits while errored and submission remains blocked.
        this.datasourceLoadError.set(true);
        this.isLoadingDatasources.set(false);
        done();
      },
    });
  }

  /** Only active projects are offered: an archived one cannot take new work,
   *  so listing it is offering a guaranteed 409. The one exception is a project
   *  named explicitly by `?project=` — see `resolveDeepLinkedProject`. */
  private loadProjects(userId: string): void {
    forkJoin([
      this.api.getProjects(userId, ['active'], { selfScoped: true }),
      this.sessions.readOwn(),
    ]).subscribe({
      next: ([projects, sessions]) => {
        this.projects.set(projects);
        this.recentSessions = sessions;
        const qp = this.route.snapshot.queryParamMap.get('project');
        if (qp && projects.some((p) => p.id === qp)) {
          this.selectedProjectId.set(qp);
          this.afterProjectSelection();
          return;
        }
        if (qp) {
          this.resolveDeepLinkedProject(qp, projects);
          return;
        }
        this.selectDefaultProject(projects);
        this.afterProjectSelection();
      },
      error: () => {
        // The picker is optional context, and the description field is where
        // the work actually is — keep the form usable rather than blank.
        this.projects.set([]);
        this.selectedProjectId.set(null);
        this.afterProjectSelection();
      },
    });
  }

  /**
   * A `?project=` the active list does not contain. Resolve it before falling
   * back to the default: if it is merely archived, keep it selected and FLAG
   * it, because quietly retargeting the job at the personal project is how a
   * job ends up somewhere nobody asked for. (The create itself is refused
   * server-side; the form shows that refusal verbatim.)
   */
  private resolveDeepLinkedProject(projectId: string, active: Project[]): void {
    this.api.getProject(projectId).subscribe((project) => {
      if (project && project.status === 'archived') {
        this.projects.set([...active, project]);
        this.selectedProjectId.set(project.id);
      } else {
        // Deleted, or no longer visible to this user — nothing to keep.
        this.selectDefaultProject(active);
      }
      this.afterProjectSelection();
    });
  }

  /** The project New chat would open in. Never lands on an archived one by
   *  accident: one is only ever in this list because the user named it
   *  explicitly. */
  private selectDefaultProject(projects: Project[]): void {
    const selectable = projects.filter((p) => p.status !== 'archived');
    const user = this.userService.currentUser();
    const defaultProject = pickNewWorkProject(selectable, {
      sessions: this.recentSessions, userId: user?.id, ownDefaultProjectId: user?.default_project_id,
    });
    this.selectedProjectId.set(defaultProject?.id ?? selectable[0]?.id ?? null);
  }

  /** Now that a project is selected, refresh eligible datasources so
   *  project-linked sources are included and pre-selected. */
  private afterProjectSelection(): void {
    this.loadDatasources();
    this.loadEffectiveDefault();
  }

  // ===== File Upload Methods =====

  triggerFileInput(): void {
    if (!this.isSubmitting()) this.fileInput.nativeElement.click();
  }

  onDragOver(event: DragEvent): void {
    event.preventDefault();
    event.stopPropagation();
    if (!this.isSubmitting()) this.isDragOver.set(true);
  }

  onDragLeave(event: DragEvent): void {
    event.preventDefault();
    event.stopPropagation();
    this.isDragOver.set(false);
  }

  async onDrop(event: DragEvent): Promise<void> {
    event.preventDefault();
    event.stopPropagation();
    this.isDragOver.set(false);
    if (this.isSubmitting()) return;
    const files = event.dataTransfer?.files;
    if (files && files.length > 0) await this.addFiles(Array.from(files));
  }

  async onFilesSelected(event: Event): Promise<void> {
    const input = event.target as HTMLInputElement;
    if (input.files && input.files.length > 0) {
      await this.addFiles(Array.from(input.files));
      input.value = '';
    }
  }

  private async addFiles(files: File[]): Promise<void> {
    const currentCount = this.filePreviews().length;
    // Job creation uploads go to POST /api/uploads (local orchestrator
    // storage), a different endpoint from the chat composer's thread
    // uploads — it genuinely allows a much bigger batch server-side
    // (orchestrator/uploads.py:53-54), so this uses FileHandlingService's
    // job-upload caps rather than its (smaller) composer defaults.
    const maxFiles = this.fileService.getJobUploadMaxFiles();
    const maxFileSizeMB = this.fileService.getJobUploadMaxFileSizeMB();
    if (currentCount + files.length > maxFiles) {
      this.errorMessage.set(`Maximum ${maxFiles} files allowed`);
      files = files.slice(0, maxFiles - currentCount);
    }
    if (files.length === 0) return;
    const {previews, rejected} = await this.fileService.createFilePreviews(files, {maxFileSizeMB, maxFiles});
    this.filePreviews.update((current) => [...current, ...previews]);
    if (rejected.length > 0) {
      // Oversize files no longer vanish silently (previously a console.warn
      // only). A 'count' rejection here would mean the pre-check above and
      // this call disagree on the same maxFiles value, which shouldn't
      // happen — but report it honestly rather than swallow it.
      const tooLarge = rejected.filter((r) => r.reason === 'size');
      this.errorMessage.set(
        tooLarge.length > 0
          ? `${tooLarge.map((r) => r.name).join(', ')} exceed${tooLarge.length === 1 ? 's' : ''} the ${maxFileSizeMB} MB limit`
          : `Maximum ${maxFiles} files allowed`,
      );
    }
    this.uploadId = null;
  }

  removeFile(fileId: string, event: Event): void {
    event.stopPropagation();
    this.filePreviews.update((current) => current.filter((f) => f.id !== fileId));
    this.uploadId = null;
  }

  // ===== Form Submission =====

  vmSizingValid(): boolean {
    return this.agentSettings?.vmSizingValid() ?? true;
  }

  /** The loads the request is built from: the tool preview (the tools
   *  baseline it re-anchors, the lite-tier holdback), the Expert detail (its
   *  config prefill) and the eligible connectors (the selection). */
  private settingsLoads(): PendingLoad[] {
    return [
      {busy: () => this.loadingWorkspacePreview(), load: this.previewLoad},
      {busy: () => this.isLoadingExpertDetail(), load: this.expertDetailLoad},
      {busy: () => this.isLoadingDatasources(), load: this.datasourceLoad},
    ];
  }

  async onSubmit(): Promise<void> {
    if (
      !this.formData.description.trim() || this.isSubmitting() || this.isUploading() ||
      this.datasourceLoadError() || !this.vmSizingValid()
    ) return;
    const start = this.startLater();
    const wrongStart = start ? startTimeProblem(start) : null;
    if (wrongStart) {
      this.errorMessage.set(this.errors.translate(null, wrongStart));
      return;
    }
    // Before any await: the button shows its loading state at once, and a
    // second click (or Enter) is refused instead of creating a second job.
    this.isSubmitting.set(true);
    this.clearError();
    let sent = false;
    try {
      const loads = this.settingsLoads();
      if (loads.some((l) => l.busy())) {
        // A click during a settings check waits for the latest answer and one
        // render, then builds the request from it. It used to be refused.
        const outcome = await settleBeforeCreate(loads, this.injector);
        if (outcome === 'timeout') this.settingsStillLoading.set(true);
        if (outcome !== 'settled' || this.datasourceLoadError() || !this.vmSizingValid()) return;
      }
      if (this.agentSettings?.memoryUnfinished?.()) {
        this.memoryUnfinished.set(true);
        return;
      }

      const files = this.filePreviews();
      if (files.length > 0 && !this.uploadId) {
        if (!(await this.uploadFiles())) return;
      }

      const request = this.buildRequest();
      sent = true;
      if (start) this.sendPlan(request, start);
      else this.sendCreate(request);
    } finally {
      if (!sent) this.isSubmitting.set(false);
    }
  }

  private sendCreate(request: JobCreateRequest): void {
    this.api.createJob(request).subscribe({
      // Back to the list, where the new job is the first row (ApiService
      // has already said "Job created").
      next: () => this.leaveAfterCreate(),
      // The form stays mounted with every selection intact, and shows what the
      // server actually objected to — `err.message` would be Angular's
      // "Http failure response for /api/jobs: 400 Bad Request", which tells the
      // user nothing about which setting to change.
      error: (err) => {
        this.isSubmitting.set(false);
        this.errorMessage.set(this.errors.translate(err, 'errors.jobs.createFailed'));
      },
    });
  }

  /** The same request, stored until its time. It then stands under "Upcoming". */
  private sendPlan(request: JobCreateRequest, start: StartTime): void {
    this.scheduled.plan(request, start).subscribe({
      next: () => this.leaveAfterCreate(),
      error: (err) => {
        this.isSubmitting.set(false);
        this.errorMessage.set(this.errors.translate(err, 'errors.jobs.createFailed'));
      },
    });
  }

  /** The sent text is cleared first: JobArtifactService outlives this page and
   *  would put it back into the next New Job form. */
  private leaveAfterCreate(): void {
    this.isSubmitting.set(false);
    this.formData = { description: '' };
    this.artifacts.reset();
    void this.router.navigate(['/jobs']);
  }

  /**
   * The request Create sends: the Expert (selector, or a complete inline copy
   * when the form changed the template), the workspace, the connectors, and
   * the task-level settings beside them — no Expert overrides on a baseline
   * (creation_ui_expert_workspace_connectors.md D2).
   */
  buildRequest(): JobCreateRequest {
    const request: JobCreateRequest = { description: this.formData.description };
    const settings = this.agentSettings;

    const selected = this.selectedExpert();
    const expert = selected && !['default', 'defaults', 'worker_base'].includes(selected.id) ? selected : null;
    const template = this.expertTemplate();
    const inline = !!(expert && template && settings?.hasExpertChanges());

    let overrides: Record<string, unknown>;
    if (inline) {
      const instructions = settings?.instructionsTab?.isModified() ? (settings.getInstructions() ?? '') : null;
      request.expert = inlineExpertSelection(template!, settings!.getExpertOverrides(), instructions);
      request.expert_based_on = expert!.id;
      overrides = settings!.getTaskOverrides();
    } else {
      if (expert) {
        // DB-backed experts (source user/global) go via expert_id — the
        // orchestrator resolves them into the job config. Bundled experts keep
        // the config_name path. Fixes the config_name=<uuid> conflation.
        if (expert.storage_kind === 'db' || ['user', 'global', 'managed'].includes(expert.source ?? '')) {
          request.expert_id = expert.id;
        } else {
          request.config_name = expert.id;
        }
      }
      // An untouched template sends nothing but its job-level settings; the
      // legacy override path stays only where no inline copy can be built.
      overrides = expert && template && !settings?.hasExpertChanges()
        ? (settings?.getTaskOverrides() ?? {})
        : (settings?.getOverrides() ?? {});
      const instructions = settings?.getInstructions();
      if (instructions && !(expert && template)) request.instructions = instructions;
    }
    if (this.uploadId) request.upload_id = this.uploadId;

    const workspaceFields = workspaceCreationFields(overrides, this.workspaceChoice());
    if ("workspace" in workspaceFields) request.workspace = workspaceFields.workspace;
    const network = this.networkTier();
    if (network) request.network_tier = network;
    const configOverride = workspaceFields.config_override;
    if (configOverride && Object.keys(configOverride).length > 0) {
      request.config_override = configOverride;
    }

    // Empty is an explicit opt-out; omission means "apply server defaults".
    request.datasource_ids = settings?.getSelectedDatasourceIds() ?? [];
    const memory = settings?.getMemory?.();
    if (memory) request.memory = memory.id;
    const mailboxes = settings?.getMailboxes?.() ?? {};
    if (Object.keys(mailboxes).length) request.config_override = {...request.config_override, mailboxes};

    const projectId = this.selectedProjectId();
    if (projectId) request.project_id = projectId;

    const priority = this.selectedPriority();
    if (priority !== 5) request.priority = priority;

    const currentUserId = this.userService.currentUserId();
    if (currentUserId) request.user_id = currentUserId;
    return request;
  }

  onSettingsChange(): void {
    this.loadToolPreview();
    this.refreshManifest();
  }

  toggleManifest(): void {
    this.manifestOpen.set(!this.manifestOpen());
    this.refreshManifest();
  }

  /** The read-only manifest view of exactly what Create would send. */
  refreshManifest(): void {
    if (!this.manifestOpen()) return;
    const request = this.buildRequest();
    const project = this.projects().find((p) => p.id === request.project_id);
    const selected = new Set(request.datasource_ids ?? []);
    const settings: Record<string, unknown> = {...(request.config_override ?? {})};
    if (request.priority !== undefined) settings['priority'] = request.priority;
    const doc = executionManifest({
      kind: 'job',
      name: this.formData.description.split(/\s+/).slice(0, 6).join(' '),
      projectName: project ? project.name : null,
      task: request.description,
      expert: request.expert ?? request.config_name ?? request.expert_id ?? null,
      workspace: request.workspace,
      network: request.network_tier,
      connectors: this.availableDatasources().filter((d) => selected.has(d.id)).map((d) => ({id: d.id, name: d.name})),
      memory: request.memory ? this.agentSettings?.getMemory()?.name : undefined,
      settings,
    });
    this.manifestText.set(toYaml(doc));
  }

  private async uploadFiles(): Promise<boolean> {
    const previews = this.filePreviews();
    const filesToUpload = previews.filter((p) => p.uploadStatus !== UploadStatus.COMPLETED);
    if (filesToUpload.length === 0) return true;

    this.isUploading.set(true);
    this.filePreviews.update((current) =>
      current.map((f) => ({ ...f, uploadStatus: UploadStatus.UPLOADING, uploadProgress: 0 })),
    );

    try {
      const files = filesToUpload.map((p) => p.file);
      const response = await new Promise<{ upload_id: string } | null>((resolve, reject) => {
        this.api.uploadFiles(files).subscribe({ next: resolve, error: reject });
      });
      if (response) {
        this.uploadId = response.upload_id;
        this.filePreviews.update((current) =>
          current.map((f) => ({ ...f, uploadStatus: UploadStatus.COMPLETED, uploadProgress: 100 })),
        );
        this.isUploading.set(false);
        return true;
      } else {
        throw new Error('Upload failed');
      }
    } catch {
      this.filePreviews.update((current) =>
        current.map((f) => ({ ...f, uploadStatus: UploadStatus.FAILED, error: 'Upload failed' })),
      );
      this.isUploading.set(false);
      this.errorMessage.set('Failed to upload files. Please try again.');
      return false;
    }
  }

  resetForm(): void {
    this.formData = { description: '' };
    if (this.taskInput) this.taskInput.nativeElement.style.height = '';
    this.filePreviews.set([]);
    this.uploadId = null;
    this.selectedExpert.set(null);
    this.selectedExpertSource.set(null);
    this.expertSelectionTouched = false;
    this.expertDetail.set(null);
    this.selectedPriority.set(5);
    this.startLater.set(null);
    this.workspaceChoice.set({kind: 'default'});
    this.networkTier.set(null);
    this.picker?.reset();
    this.agentSettings?.resetAll();
    this.selectDefaultProject(this.projects());
    this.afterProjectSelection();
    this.artifacts.reset();
  }

  clearError(): void {
    this.errorMessage.set(null);
    this.settingsStillLoading.set(false);
    this.memoryUnfinished.set(false);
  }

  /** Leave the create form and return to the job list. */
  cancel(): void {
    this.router.navigate(['/jobs']);
  }
}
