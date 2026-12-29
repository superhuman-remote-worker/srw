import {ChangeDetectionStrategy, Component, OnInit, computed, inject, signal} from '@angular/core';
import {Router} from '@angular/router';
import {TranslocoPipe, TranslocoService} from '@jsverse/transloco';
import {ResourceScope} from '../../core/models/workspace-template.model';
import {VOICE_STAGES, Voice, VoiceEngine, VoiceItem, hasStages} from '../../core/models/voice.model';
import {ApiService} from '../../core/services/api.service';
import {ModelService, chatModelLabels} from '../../core/services/model.service';
import {UserService} from '../../core/services/user.service';
import {ViewportService} from '../../core/services/viewport.service';
import {AppButtonComponent} from '../../ui/button';
import {AppIconComponent} from '../../ui/icon';
import {AppIconButtonComponent} from '../../ui/icon-button';
import {AppMenuComponent, AppMenuItemComponent, AppMenuTriggerDirective} from '../../ui/menu';
import {AppSpinnerComponent} from '../../ui/spinner';
import {injectScopeOptions} from '../workspaces/scope-options';
import {VoiceDeleteDialogComponent, VoiceToDelete} from './voice-delete-dialog.component';
import {VoiceEditorNavigationState} from './voice-pipeline-editor.component';

/** The voices the signed-in person may use, on `/voice-pipelines`. */
@Component({
  selector: 'app-voice-pipelines-list',
  standalone: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [
    TranslocoPipe, AppButtonComponent, AppIconComponent, AppIconButtonComponent, AppMenuComponent, AppMenuItemComponent,
    AppMenuTriggerDirective, AppSpinnerComponent, VoiceDeleteDialogComponent,
  ],
  template: `
    <div class="voices">
      <header class="head">
        <div>
          <h1>{{ 'voicePipelines.title' | transloco }}</h1>
          <p class="subtitle">{{ 'voicePipelines.subtitle' | transloco }}</p>
        </div>
        <app-button variant="primary" (clicked)="create()">{{ 'voicePipelines.new' | transloco }}</app-button>
      </header>

      @if (error()) {
        <div class="banner err" role="alert">
          {{ error() }}
          <app-button variant="secondary" size="sm" (clicked)="load()">{{ 'workspaces.list.retry' | transloco }}</app-button>
        </div>
      }
      @if (voices(); as rows) {
        @if (!rows.length) {
          <p class="empty">{{ 'voicePipelines.list.empty' | transloco }}</p>
        } @else {
          <table class="app-table">
            <thead><tr>
              <th>{{ 'voicePipelines.list.colName' | transloco }}</th>
              @if (!viewport.isMobile()) {
                <th>{{ 'voicePipelines.list.colEngine' | transloco }}</th>
                <th>{{ 'voicePipelines.list.colScope' | transloco }}</th>
              }
              <th class="actions-col">{{ 'voicePipelines.list.colActions' | transloco }}</th>
            </tr></thead>
            <tbody>
              @for (voice of rows; track voice.id) {
                <tr>
                  <td>
                    <button type="button" class="link" (click)="open(voice)">{{ voice.display_name }}</button>
                    @if (voice.description) { <small class="desc">{{ voice.description }}</small> }
                    @if (viewport.isMobile()) {
                      <small class="desc">{{ madeOf(voice) }}</small>
                      @if (whose(voice); as whose) { <small class="desc">{{ whose }}</small> }
                    }
                  </td>
                  @if (!viewport.isMobile()) {
                    <td>{{ madeOf(voice) }}</td>
                    <td>{{ whose(voice) }}</td>
                  }
                  <td class="actions-col">
                    @if (viewport.isMobile()) {
                      <app-icon-button variant="ghost" size="sm" [ariaLabel]="'workspaces.list.moreActions' | transloco"
                        [appMenuTrigger]="rowMenu" menuPlacement="bottom-end"><app-icon size="sm">more_vert</app-icon></app-icon-button>
                      <app-menu #rowMenu>
                        <app-menu-item (activated)="duplicate(voice)">{{ 'workspaces.editor.duplicate' | transloco }}</app-menu-item>
                        @if (canDelete(voice)) { <app-menu-item tone="danger" (activated)="askDelete(voice)">{{ 'common.delete' | transloco }}</app-menu-item> }
                      </app-menu>
                    } @else {
                      <app-icon-button size="sm" variant="ghost" [ariaLabel]="'workspaces.editor.duplicate' | transloco"
                        [tooltip]="'workspaces.editor.duplicate' | transloco" (clicked)="duplicate(voice)"><app-icon size="sm">content_copy</app-icon></app-icon-button>
                      @if (canDelete(voice)) {
                        <app-icon-button size="sm" variant="danger" [ariaLabel]="'common.delete' | transloco"
                          [tooltip]="'common.delete' | transloco" (clicked)="askDelete(voice)"><app-icon size="sm">delete</app-icon></app-icon-button>
                      }
                    }
                  </td>
                </tr>
              }
            </tbody>
          </table>
        }
      } @else if (!error()) {
        <app-spinner />
      }

      <app-voice-delete-dialog [voice]="pendingDelete()" (closed)="pendingDelete.set(null)" (deleted)="pendingDelete.set(null); load()" />
    </div>
  `,
  styles: [`
    :host { display: block; height: 100%; overflow-y: auto; }
    .voices { padding: 1rem 1.5rem; max-width: 1100px; margin: 0 auto; }
    .head { display: flex; justify-content: space-between; align-items: flex-start; gap: 1rem; margin-bottom: 1rem; }
    .head app-button { flex-shrink: 0; }
    .subtitle { margin: 0.25rem 0 0; color: var(--text-muted); font-size: 0.875rem; }
    td { vertical-align: top; overflow-wrap: anywhere; }
    .link { background: none; border: 0; padding: 0; color: var(--text-primary); font: inherit; font-weight: 500; cursor: pointer; text-align: left; overflow-wrap: anywhere; }
    .link:hover { text-decoration: underline; }
    .link:focus-visible { outline: 2px solid var(--accent-color); outline-offset: 2px; }
    .desc { display: block; color: var(--text-muted); }
    .actions-col { text-align: right; white-space: nowrap; }
    .empty { color: var(--text-muted); padding: 1rem 0; }
    .banner { margin-bottom: 1rem; padding: 0.5rem 0.75rem; border-radius: var(--radius-control); display: flex; gap: 0.75rem; align-items: center; }
    .banner.err { background: var(--danger-tint); color: var(--danger); }
    @media (width <= 768px) { .voices { padding: 1rem; } }
  `],
})
export class VoicePipelinesListComponent implements OnInit {
  private readonly api = inject(ApiService);
  private readonly router = inject(Router);
  private readonly transloco = inject(TranslocoService);
  private readonly users = inject(UserService);
  private readonly models = inject(ModelService);
  protected readonly viewport = inject(ViewportService);
  private readonly scopeLabel: (scope: ResourceScope) => string = injectScopeOptions(() => undefined).label;

  /** Null until they are read. */
  readonly voices = signal<Voice[] | null>(null);
  readonly error = signal('');
  readonly pendingDelete = signal<VoiceToDelete | null>(null);
  private readonly modelLabels = computed(() => new Map([
    ...Object.entries(chatModelLabels(this.models.models())),
    ...[this.models.whisperModels(), this.models.ttsModels(), this.models.liveVoiceModels()].flat().map((m) => [m.id, m.label] as [string, string]),
  ]));

  ngOnInit(): void {
    this.models.load();
    this.load();
  }

  load(): void {
    this.error.set('');
    this.api.listVoices().subscribe({
      next: (rows) => this.voices.set([...rows].sort((a, b) => a.display_name.localeCompare(b.display_name))),
      error: () => {
        this.voices.set(null);
        this.error.set(this.transloco.translate('voicePipelines.list.failed'));
      },
    });
  }

  /** The model or models and the voice a person hears, each by the name people read. */
  madeOf({engine}: Voice): string {
    const models = hasStages(engine) ? VOICE_STAGES.map((stage) => engine[stage]?.model) : [(engine as Partial<VoiceEngine> | null)?.model];
    const {voice, voice_label} = (hasStages(engine) ? engine.tts : engine as Partial<VoiceEngine> | null) ?? {};
    return [...models.map((model) => model && (this.modelLabels().get(model) ?? model)), voice_label || voice].filter(Boolean).join(' · ');
  }

  /** Where it stands, and that everybody may use it where its place does not say so. */
  whose({scope, is_global}: Voice): string {
    if (!scope) return '';
    return this.scopeLabel(scope) + (is_global && scope.kind !== 'Catalog' ? ` · ${this.transloco.translate('voicePipelines.list.shared')}` : '');
  }

  create(): void {
    void this.router.navigate(['/voice-pipelines/new']);
  }

  open(voice: Voice): void {
    if (voice.manifest_uid) void this.router.navigate(['/voice-pipelines', voice.manifest_uid]);
  }

  duplicate(voice: Voice): void {
    if (!voice.manifest_uid) return;
    this.error.set('');
    this.api.getResource<VoiceItem>(voice.manifest_uid).subscribe({
      next: (item) => {
        const state: VoiceEditorNavigationState = {duplicateOf: item.resource};
        void this.router.navigate(['/voice-pipelines/new'], {state});
      },
      error: () => this.error.set(this.transloco.translate('voicePipelines.errors.loadFailed')),
    });
  }

  askDelete(voice: Voice): void {
    if (voice.manifest_uid) this.pendingDelete.set({id: voice.id, uid: voice.manifest_uid, name: voice.display_name});
  }

  /** Only keeps a button that cannot work off the page: the server decides, for a project's voices alone. */
  canDelete(voice: Voice): boolean {
    const user = this.users.currentUser();
    const kind = voice.scope?.kind;
    if (!user || !voice.manifest_uid) return false;
    return !!user.is_admin || kind === 'Project' || (kind !== 'Catalog' && voice.owner_id === user.id);
  }
}
