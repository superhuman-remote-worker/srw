import {ChangeDetectionStrategy, Component, ElementRef, Injector, OnInit, computed, inject, signal} from '@angular/core';
import {HttpErrorResponse} from '@angular/common/http';
import {ActivatedRoute, Router} from '@angular/router';
import {TranslocoPipe, TranslocoService} from '@jsverse/transloco';
import {ACCOUNT_ME} from '../../core/models/workspace-template.model';
import {VoiceDocument, VoiceItem, VoiceUse} from '../../core/models/voice.model';
import {ApiService} from '../../core/services/api.service';
import {ModelService} from '../../core/services/model.service';
import {UserService} from '../../core/services/user.service';
import {focusRefused} from '../../core/util/focus-refused';
import {EditorHeaderComponent} from '../../shell/editor-header/editor-header.component';
import {AppButtonComponent} from '../../ui/button';
import {AppFormFieldComponent} from '../../ui/form-field';
import {AppInputComponent} from '../../ui/input';
import {AppSelectComponent} from '../../ui/select';
import {AppSpinnerComponent} from '../../ui/spinner';
import {injectScopeOptions} from '../workspaces/scope-options';
import {canEditItem, displayName, expectedVersionKey} from '../workspaces/workspace-template-utils';
import {VoiceDeleteDialogComponent, VoiceToDelete} from './voice-delete-dialog.component';
import {VoiceEngineComponent} from './voice-engine.component';
import {
  VOICE_KINDS, VoiceField, VoiceFormValue, VoiceKind, copyOf, emptyVoice, fieldRefusal, fromVoice, toVoice, voicesOf, withKind,
} from './voice-pipeline-utils';
import {VoiceTextFieldComponent} from './voice-text-field.component';
import {VoiceUsesComponent} from './voice-uses.component';

export interface VoiceEditorNavigationState {
  duplicateOf?: VoiceDocument;
}

/**
 * `/voice-pipelines/new` and `/voice-pipelines/:uid` (browser_live_talk.md
 * §4.10): one stored voice, that is what it is made of and how it speaks.
 * Stored as a manifest, like a workspace template, because only that carries
 * who may use it.
 */
@Component({
  selector: 'app-voice-pipeline-editor',
  standalone: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [
    TranslocoPipe, AppButtonComponent, AppFormFieldComponent, AppInputComponent, AppSelectComponent, AppSpinnerComponent,
    EditorHeaderComponent, VoiceDeleteDialogComponent, VoiceEngineComponent, VoiceTextFieldComponent, VoiceUsesComponent,
  ],
  template: `
    <app-editor-header [heading]="heading()" [backLabel]="'voicePipelines.title' | transloco" backLink="/voice-pipelines">
      <div editorActions class="head-actions">
        @if (item()) {
          <app-button variant="secondary" (clicked)="duplicate()">{{ 'workspaces.editor.duplicate' | transloco }}</app-button>
        }
        @if (value().kind && !readOnly()) {
          <app-button variant="primary" [loading]="saving()" (clicked)="save()">{{ 'common.save' | transloco }}</app-button>
        }
      </div>
      @if (error()) { <div editorAlert class="banner err" role="alert">{{ error() }}</div> }
    </app-editor-header>

    <div class="editor">
      @if (readOnly()) { <div class="banner info">{{ 'voicePipelines.editor.notEditable' | transloco }}</div> }
      @if (conflict()) {
        <div class="banner err" role="alert">
          {{ 'voicePipelines.errors.versionConflict' | transloco }}
          <app-button variant="secondary" size="sm" (clicked)="load()">{{ 'workspaces.editor.reload' | transloco }}</app-button>
        </div>
      }
      @if (saved()) { <div class="banner ok" role="status">{{ 'workspaces.editor.saved' | transloco }}</div> }

      @if (loading()) {
        <app-spinner />
      } @else if (value().kind) {
        <section class="card">
          <div class="row">
            <app-form-field forId="srw-voice-name" [required]="true" [label]="'voicePipelines.form.name' | transloco" [error]="fieldErrors().name ?? ''">
              <app-input inputId="srw-voice-name" [value]="value().displayName" [invalid]="!!fieldErrors().name" [disabled]="readOnly()" [maxLength]="200"
                (valueChange)="patch({displayName: $event}, 'name')" />
            </app-form-field>
            <app-form-field forId="srw-voice-scope" [label]="'workspaces.form.saveTo' | transloco">
              <app-select inputId="srw-voice-scope" [value]="scopeKey()" [disabled]="readOnly() || !!item()" (changed)="setScope($event)">
                @for (option of scopeOptions(); track option.key) { <option [value]="option.key">{{ option.label }}</option> }
              </app-select>
            </app-form-field>
          </div>
          <app-form-field forId="srw-voice-description" [label]="'voicePipelines.form.description' | transloco"
            [optional]="'voicePipelines.form.optional' | transloco">
            <app-input inputId="srw-voice-description" [value]="value().description" [disabled]="readOnly()" (valueChange)="patch({description: $event})" />
          </app-form-field>
          <app-voice-text-field [label]="'voicePipelines.form.speaks' | transloco" [info]="'voicePipelines.form.speaksInfo' | transloco"
            [placeholder]="'voicePipelines.form.speaksPlaceholder' | transloco" [value]="value().prompt" [rows]="6"
            [disabled]="readOnly()" [error]="fieldErrors().prompt ?? ''" (edited)="patch({prompt: $event}, 'prompt')" />
        </section>

        <section class="card">
          <h2>{{ 'voicePipelines.kind.label' | transloco }}</h2>
          <app-voice-engine [value]="value()" [readOnly]="readOnly()" [errors]="fieldErrors()"
            (changed)="patch($event, 'model', 'voice', 'voice_label', 'speech_eagerness')" />
        </section>

        @if (uses(); as places) {
          <section class="card">
            <h2>{{ 'voicePipelines.uses.title' | transloco }}</h2>
            @if (places.length) { <app-voice-uses [uses]="places" /> }
            @else { <p class="none">{{ 'voicePipelines.uses.none' | transloco }}</p> }
          </section>
        }

        <!-- Delete stays down here, away from Save. -->
        @if (item() && !readOnly()) {
          <footer class="actions">
            <app-button variant="danger" (clicked)="askDelete()">{{ 'common.delete' | transloco }}</app-button>
          </footer>
        }
      } @else if (!error()) {
        <h2 class="ask" id="srw-voice-ask">{{ 'voicePipelines.ask' | transloco }}</h2>
        <div class="kinds" role="group" aria-labelledby="srw-voice-ask">
          @for (kind of kinds; track kind) {
            <button type="button" class="kind" [disabled]="missing(kind)" (click)="choose(kind)">
              <strong>{{ 'voicePipelines.kind.' + kind + '.title' | transloco }}</strong>
              <span>{{ 'voicePipelines.kind.' + kind + '.what' | transloco }}</span>
              @if (missing(kind)) {
                <span class="missing">{{ 'voicePipelines.kind.' + kind + '.missing' | transloco }}</span>
              } @else if (kind === 'pipeline') {
                <span>{{ 'voicePipelines.kind.pipeline.later' | transloco }}</span>
              }
            </button>
          }
        </div>
      }
    </div>

    <app-voice-delete-dialog [voice]="pendingDelete()" (closed)="pendingDelete.set(null)" (deleted)="leave()" />
  `,
  styles: [`
    :host { display: block; height: 100%; overflow-y: auto; --editor-width: 920px; }
    .editor { padding: 1rem 1.5rem 3rem; max-width: var(--editor-width); margin: 0 auto; }
    .head-actions { display: flex; gap: 0.5rem; }
    .card { display: flex; flex-direction: column; gap: 0.75rem; background: var(--panel-bg); border: 1px solid var(--border-hairline); padding: 1.25rem; border-radius: var(--radius-surface); margin-bottom: 1rem; }
    h2 { margin: 0; font-size: 1rem; }
    .row { display: flex; gap: 1rem; align-items: flex-start; }
    .row > * { flex: 1; min-width: 0; }
    .none { margin: 0; color: var(--text-muted); }
    .ask { margin: 1rem 0; overflow-wrap: anywhere; }
    .kinds { display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); gap: 1rem; }
    .kind { display: flex; flex-direction: column; gap: 0.5rem; padding: 1.25rem; text-align: left; font: inherit; font-size: 0.875rem; color: var(--text-secondary); background: var(--panel-bg); border: 1px solid var(--border-color); border-radius: var(--radius-surface); cursor: pointer; }
    .kind strong { font-size: 1rem; color: var(--text-primary); }
    .kind:hover:enabled { border-color: var(--accent-color); }
    .kind:focus-visible { outline: 2px solid var(--accent-color); outline-offset: 2px; }
    .kind:disabled { cursor: not-allowed; border-style: dashed; }
    .kind .missing { color: var(--text-primary); }
    .banner { margin-bottom: 1rem; padding: 0.5rem 0.75rem; border-radius: var(--radius-control); display: flex; gap: 0.75rem; align-items: center; font-size: 0.875rem; }
    app-editor-header .banner { margin-bottom: 0; }
    .banner.ok { background: var(--success-tint); color: var(--success); }
    .banner.err { background: var(--danger-tint); color: var(--danger); }
    .banner.info { background: var(--info-tint); color: var(--text-primary); }
    @media (width <= 768px) {
      .editor { padding: 0.75rem 1rem 3rem; }
      .card { padding: 1rem; }
      .row { flex-direction: column; }
      .row > * { width: 100%; }
      .kinds { grid-template-columns: minmax(0, 1fr); }
    }
  `],
})
export class VoicePipelineEditorComponent implements OnInit {
  private readonly api = inject(ApiService);
  private readonly host = inject<ElementRef<HTMLElement>>(ElementRef, {optional: true});
  private readonly injector = inject(Injector);
  private readonly models = inject(ModelService);
  private readonly router = inject(Router);
  private readonly route = inject(ActivatedRoute);
  private readonly transloco = inject(TranslocoService);
  private readonly users = inject(UserService);
  /** Router state is only readable during construction. */
  private readonly duplicateOf = (this.router.getCurrentNavigation()?.extras.state as VoiceEditorNavigationState | undefined)?.duplicateOf;
  private readonly uid = this.route.snapshot.paramMap.get('uid');

  readonly item = signal<VoiceItem | null>(null);
  readonly value = signal<VoiceFormValue>(emptyVoice(ACCOUNT_ME));
  readonly loading = signal(false);
  readonly saving = signal(false);
  readonly saved = signal(false);
  readonly conflict = signal(false);
  readonly error = signal('');
  readonly fieldErrors = signal<Partial<Record<VoiceField, string>>>({});
  /** What names this voice; null when it is not stored, or the server does not say. */
  readonly uses = signal<VoiceUse[] | null>(null);
  readonly pendingDelete = signal<VoiceToDelete | null>(null);

  protected readonly kinds = VOICE_KINDS;
  protected readonly scopeOptions = injectScopeOptions(() => this.item()?.resource.metadata.scope).options;
  protected readonly scopeKey = computed(() => `${this.value().scope.kind}/${this.value().scope.name}`);
  readonly readOnly = computed(() => {
    const item = this.item();
    return !!item && !canEditItem(item, this.users.currentUser());
  });

  ngOnInit(): void {
    this.models.load();
    if (this.uid) this.load();
    else if (this.duplicateOf) {
      const name = this.transloco.translate('voicePipelines.editor.copyName', {name: displayName(this.duplicateOf)});
      this.value.set(copyOf(this.duplicateOf, name));
    }
  }

  /** The title: what is stored, not what is being typed. */
  protected heading(): string {
    const item = this.item();
    return item ? displayName(item.resource) : this.uid ? '' : this.transloco.translate('voicePipelines.new');
  }

  load(): void {
    if (!this.uid) return;
    this.conflict.set(false);
    this.error.set('');
    this.fieldErrors.set({});
    this.loading.set(true);
    this.api.getResource<VoiceItem>(this.uid).subscribe({
      next: (item) => {
        this.item.set(item);
        this.value.set(fromVoice(item.resource));
        this.loading.set(false);
        if (item.linkedId) {
          this.api.getVoiceUses(item.linkedId).subscribe({next: (uses) => this.uses.set(uses), error: () => this.uses.set(null)});
        }
      },
      error: (error) => {
        this.loading.set(false);
        this.error.set(this.detail(error) ?? this.transloco.translate('voicePipelines.errors.loadFailed'));
      },
    });
  }

  /** A model of this kind is missing. Not said before the models are read. */
  protected missing(kind: VoiceKind): boolean {
    return !this.models.loading() && !voicesOf(kind, this.models.liveVoiceModels()).length;
  }

  choose(kind: VoiceKind): void {
    this.patch(withKind(this.value(), kind, this.models.liveVoiceModels()));
  }

  /** Changes the form; the refusals of the changed fields no longer hold. */
  patch(change: Partial<VoiceFormValue>, ...fields: VoiceField[]): void {
    this.value.update((value) => ({...value, ...change}));
    this.saved.set(false);
    this.fieldErrors.update((errors) => Object.fromEntries(Object.entries(errors).filter(([field]) => !fields.includes(field as VoiceField))));
  }

  protected setScope(key: string | null): void {
    const option = this.scopeOptions().find((o) => o.key === key);
    if (option) this.patch({scope: {...option.scope}}, 'name');
  }

  save(): void {
    if (this.saving()) return;
    this.error.set('');
    this.saved.set(false);
    this.conflict.set(false);
    const item = this.item();
    const document = toVoice(this.value(), item?.resource);
    const missing: Partial<Record<VoiceField, string>> = {};
    if (!this.value().displayName.trim()) missing.name = this.transloco.translate('voicePipelines.errors.name');
    if (!document.spec.runtime.config.config.live.engine.model) missing.model = this.transloco.translate('voicePipelines.errors.model');
    if (Object.keys(missing).length) return this.refuse(missing);
    this.fieldErrors.set({});

    this.saving.set(true);
    this.api.applyManifest(document, item ? {[expectedVersionKey(item.resource)]: item.resourceVersion} : undefined).subscribe({
      next: ({resources: [stored]}) => {
        this.saving.set(false);
        if (item) {
          this.item.set({...item, resource: document, resourceVersion: stored?.resourceVersion ?? item.resourceVersion});
          this.saved.set(true);
        } else if (stored?.changed === false) {
          // The same voice stands under this name already: nothing was made.
          this.nameTaken();
        } else {
          void this.router.navigate(stored?.uid ? ['/voice-pipelines', stored.uid] : ['/voice-pipelines']);
        }
      },
      error: (error) => {
        this.saving.set(false);
        this.refused(error);
      },
    });
  }

  duplicate(): void {
    const state: VoiceEditorNavigationState = {duplicateOf: this.item()!.resource};
    void this.router.navigate(['/voice-pipelines/new'], {state});
  }

  askDelete(): void {
    const item = this.item()!;
    this.pendingDelete.set({id: item.linkedId, uid: item.uid, name: displayName(item.resource)});
  }

  leave(): void {
    this.pendingDelete.set(null);
    void this.router.navigate(['/voice-pipelines']);
  }

  private refused(error: unknown): void {
    if (error instanceof HttpErrorResponse && error.status === 409) {
      if (this.item()) this.conflict.set(true);
      else this.nameTaken();
      return;
    }
    const detail = this.detail(error);
    const refusal = detail && fieldRefusal(detail);
    if (refusal) this.refuse({[refusal.field]: refusal.message});
    else this.error.set(detail ?? this.transloco.translate('voicePipelines.errors.saveFailed'));
  }

  private nameTaken(): void {
    this.refuse({name: this.transloco.translate('voicePipelines.errors.nameTaken')});
  }

  private refuse(errors: Partial<Record<VoiceField, string>>): void {
    this.fieldErrors.set(errors);
    focusRefused(this.host, this.injector);
  }

  /** The server's own words: a plain text, or a manifest's `{message, path}`. */
  private detail(error: unknown): string | null {
    const detail = (error as {error?: {detail?: unknown}} | null)?.error?.detail;
    if (typeof detail === 'string') return detail;
    const message = (detail as {message?: unknown} | null | undefined)?.message;
    return typeof message === 'string' ? message : null;
  }
}
