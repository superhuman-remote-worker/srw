import {ChangeDetectionStrategy, Component, computed, inject, signal, viewChild} from '@angular/core';
import {RouterLink} from '@angular/router';
import {TranslocoPipe} from '@jsverse/transloco';
import {injectProjectName} from '../../../core/pipes/project-name.pipe';
import {CloudRootService} from '../../../core/services/cloud-root.service';
import {PersistentChatService} from '../../../core/services/persistent-chat.service';
import {UserService} from '../../../core/services/user.service';
import {AppButtonComponent} from '../../../ui/button';
import {AppDialogComponent} from '../../../ui/dialog';
import {AppIconComponent} from '../../../ui/icon';
import {AppSelectComponent} from '../../../ui/select';
import {WorkspacePickerComponent} from '../../agent-settings/workspace-picker.component';
import {choiceBackend} from '../../workspaces/workspace-template-utils';

/** Defaults the server took up from Virtual, and says why (`sources.tier`). */
const LIFTED = new Set(['expert_shell', 'cloud_connectors']);

/**
 * What a new chat will use, on one quiet line above its input: the project and
 * the workspace, each with its own way to change it, so neither is a surprise
 * after the first message. Beside them, while the user never connected their
 * cloud, the offer to do so: an unconnected cloud is not attached, and this is
 * the only word about it.
 *
 * After a refused start the recovery card has the workspace choice; only the
 * project stays here, since it can be what was refused.
 */
@Component({
  selector: 'app-draft-target',
  standalone: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [
    RouterLink, TranslocoPipe, AppButtonComponent, AppDialogComponent, AppIconComponent, AppSelectComponent,
    WorkspacePickerComponent,
  ],
  styleUrl: './draft-target.component.scss',
  template: `
    <div class="target" role="group" data-testid="draft-target" [attr.aria-label]="'chat.draft.targetLabel' | transloco"
         [attr.aria-busy]="chat.draftDefaultsLoading()">
      @if (chat.draftProjects().length > 0) {
        <span class="target__project" data-testid="draft-project">
          <app-icon size="sm">folder</app-icon>
          <app-select size="sm" [value]="chat.draftProjectId() ?? ''" [ariaLabel]="'chat.draft.project' | transloco"
                      (changed)="pickProject($event)">
            @if (!chat.draftProjectId()) {
              <option value="">{{ 'chat.draft.noProject' | transloco }}</option>
            }
            @for (project of chat.draftProjects(); track project.id) {
              <option [value]="project.id">{{ projectName(project.name, project.id) }}</option>
            }
          </app-select>
        </span>
      }
      @if (!recovering() && workspaceKnown()) {
        <button type="button" class="target__workspace" data-testid="draft-workspace" aria-haspopup="dialog"
                (click)="editing.set(true)">
          <app-icon size="sm">dns</app-icon>
          <span class="target__sr">{{ 'agentSettings.workspacePicker.label' | transloco }}: </span>
          <span class="target__text">
            @if (workspaceLabel(); as label) {
              {{ label }}
            } @else {
              {{ workspaceKey() | transloco }}@if (reasonKey(); as reason) {<span class="target__why"> ({{ reason | transloco }})</span>}
            }
          </span>
        </button>
      }
      @if (offersCloud()) {
        <a class="target__cloud" routerLink="/datasources" data-testid="draft-connect-cloud">
          <span class="target__full">{{ (inPersonalProject() ? 'chat.draft.connectCloud' : 'chat.draft.connectCloudPersonal') | transloco }}</span>
          <span class="target__short" aria-hidden="true">{{ 'chat.draft.connectCloudShort' | transloco }}</span>
        </a>
      }
    </div>

    <app-dialog [open]="editing()" [title]="'agentSettings.workspacePicker.label' | transloco"
                [closeLabel]="'common.close' | transloco" [closeOnEsc]="!picker()?.customizing()" (closed)="editing.set(false)">
      @defer (when editing()) {
        <app-workspace-picker #picker role="session" labelKey="agentSettings.workspacePicker.templateLabel"
          [projectId]="chat.draftProjectId()" [preview]="chat.draftWorkspacePreview()"
          [choice]="chat.draftWorkspaceChoice()" (choiceChange)="chat.setDraftWorkspaceChoice($event)"
          [showNetwork]="true" [networkPreview]="chat.draftNetworkPreview()"
          [networkTier]="chat.draftNetworkTier()" (networkTierChange)="chat.setDraftNetworkTier($event)" />
      }
      <div appDialogActions>
        <app-button variant="secondary" (clicked)="editing.set(false)">{{ 'common.close' | transloco }}</app-button>
      </div>
    </app-dialog>
  `,
})
export class DraftTargetComponent {
  protected readonly chat = inject(PersistentChatService);
  private readonly cloudRoot = inject(CloudRootService);
  private readonly user = inject(UserService);
  protected readonly projectName = injectProjectName();
  protected readonly picker = viewChild<WorkspacePickerComponent>('picker');

  protected readonly editing = signal(false);
  protected readonly recovering = computed(() => this.chat.outbox().length > 0);

  private readonly backend = computed(() =>
    choiceBackend(this.chat.draftWorkspaceChoice(), this.chat.draftWorkspacePreview()));
  /** False until the first preview is in: nothing is claimed before it. */
  protected readonly workspaceKnown = computed(() => !!this.backend());
  /** A picked template's own words; empty for the default and "no workspace". */
  protected readonly workspaceLabel = computed(() => {
    const choice = this.chat.draftWorkspaceChoice();
    return choice.kind === 'ref' ? choice.label : '';
  });
  protected readonly workspaceKey = computed(() => {
    if (this.chat.draftWorkspaceChoice().kind === 'inline') return 'agentSettings.workspacePicker.custom';
    const backend = this.backend();
    return `agentSettings.workspacePicker.mode.${backend === 'sandbox' ? 'container' : backend}`;
  });
  /** Why the default is not the plain one; the ordinary defaults need no word. */
  protected readonly reasonKey = computed(() => {
    const tier = this.chat.draftWorkspacePreview()?.sources?.tier;
    return this.chat.draftWorkspaceChoice().kind === 'default' && tier && LIFTED.has(tier)
      ? `agentSettings.workspacePicker.layer.${tier}`
      : null;
  });

  /** Offered only where connecting is possible and was never done: a cloud
   *  that failed or was disconnected says so where it is used. */
  protected readonly offersCloud = computed(() => {
    const status = this.cloudRoot.status();
    return !this.recovering() && status?.supported === true && status.state === 'not_connected';
  });
  /** My cloud reaches the Sessions of the personal project alone, so in
   *  another project the offer says which ones it is about. */
  protected readonly inPersonalProject = computed(() => {
    const own = this.user.currentUser()?.default_project_id;
    return !own || this.chat.draftProjectId() === own;
  });

  constructor() {
    this.cloudRoot.load();
  }

  protected pickProject(id: string | null): void {
    if (id) this.chat.setDraftProject(id);
  }
}
