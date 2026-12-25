import {ChangeDetectionStrategy, Component, ElementRef, Injector, OnInit, computed, inject, signal} from '@angular/core';
import {HttpErrorResponse} from '@angular/common/http';
import {ActivatedRoute, Router} from '@angular/router';
import {TranslocoPipe, TranslocoService} from '@jsverse/transloco';
import {Subscription} from 'rxjs';
import {ACCOUNT_ME} from '../../core/models/workspace-template.model';
import {VoiceChoices, VoiceDetails, VoiceDocument, VoiceItem, VoiceUse} from '../../core/models/voice.model';
import {ApiService} from '../../core/services/api.service';
import {ModelService} from '../../core/services/model.service';
import {UserService} from '../../core/services/user.service';
import {ViewModeService} from '../../core/services/view-mode.service';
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
  VOICE_BASES, VoiceBase, VoiceFormValue, copyOf, emptyVoice, fieldRefusal, fromVoice, liveOf, pipelineKind, projectsOf, standingErrors, toVoice,
  voicesOf, withKind,
} from './voice-pipeline-utils';
import {VoiceQuickCheckComponent} from './voice-quick-check.component';
import {VoiceSituationsComponent} from './voice-situations.component';
import {VoiceErrors, draftProblems, drawnPaths, noRoom} from './voice-stages';
import {VoiceSharingComponent} from './voice-sharing.component';
import {VoiceTalkTestComponent} from './voice-talk-test.component';
import {languageOf} from './voice-tests';
import {VoiceTextFieldComponent} from './voice-text-field.component';
import {problemText, voiceLanguage} from './voice-texts';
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
    EditorHeaderComponent, VoiceDeleteDialogComponent, VoiceEngineComponent, VoiceQuickCheckComponent, VoiceSharingComponent,
    VoiceSituationsComponent, VoiceTalkTestComponent, VoiceTextFieldComponent, VoiceUsesComponent,
  ],
  host: {'[class.beside]': '!!value().kind'},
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
      <div class="settings">
        @if (readOnly()) { <div class="banner info">{{ 'voicePipelines.editor.' + (shared() && sharing() ? 'sharedByMe' : 'notEditable') | transloco }}</div> }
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
              <app-form-field forId="srw-voice-name" [required]="true" [label]="'voicePipelines.form.name' | transloco" [error]="fieldErrors()['name'] ?? ''">
                <app-input inputId="srw-voice-name" [value]="value().displayName" [invalid]="!!fieldErrors()['name']" [disabled]="readOnly()" [maxLength]="200"
                  (valueChange)="patch({displayName: $event})" />
              </app-form-field>
              <app-form-field forId="srw-voice-scope" [label]="'workspaces.form.saveTo' | transloco">
                <app-select inputId="srw-voice-scope" [value]="scopeKey()" [disabled]="readOnly() || !!item()" (changed)="setScope($event)">
                  @for (option of scopeOptions(); track option.key) { <option [value]="option.key">{{ option.label }}</option> }
                </app-select>
              </app-form-field>
            </div>
            @if (sharing(); as voice) { <app-voice-sharing [voice]="voice" [shared]="shared()" (changed)="sharingChanged($event)" /> }
            <app-form-field forId="srw-voice-description" [label]="'voicePipelines.form.description' | transloco"
              [optional]="'voicePipelines.form.optional' | transloco">
              <app-input inputId="srw-voice-description" [value]="value().description" [disabled]="readOnly()" (valueChange)="patch({description: $event})" />
            </app-form-field>
            <app-voice-text-field [label]="'voicePipelines.form.speaks' | transloco" [info]="'voicePipelines.form.speaksInfo' | transloco"
              [placeholder]="'voicePipelines.form.speaksPlaceholder' | transloco" [value]="value().prompt" [rows]="6"
              [disabled]="readOnly()" [error]="fieldErrors()['prompt'] ?? ''" (edited)="patch({prompt: $event})" />
            @for (text of warnings(); track text) { <p class="warn" role="status">{{ text }}</p> }
          </section>

          <section class="card">
            <h2>{{ 'voicePipelines.kind.label' | transloco }}</h2>
            <app-voice-engine [value]="value()" [readOnly]="readOnly()" [errors]="fieldErrors()" [choices]="choices()"
              [choicesFailed]="choicesFailed()" [room]="room()" (changed)="patch($event)" (retry)="loadChoices()" />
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
            @for (base of bases; track base) {
              <button type="button" class="kind" [disabled]="missing(base)" (click)="choose(base)">
                <strong>{{ 'voicePipelines.kind.' + base + '.title' | transloco }}</strong>
                <span>{{ 'voicePipelines.kind.' + base + '.what' | transloco }}</span>
                @if (missing(base)) {
                  <span class="missing">{{ 'voicePipelines.kind.' + base + '.missing' | transloco }}</span>
                }
              </button>
            }
          </div>
        }
      </div>

      @if (!loading() && value().kind) {
        <aside class="tests" [attr.aria-label]="'voicePipelines.editor.tests' | transloco">
          @if (cannotSpeak()) { <p class="notYet">{{ 'voicePipelines.editor.cannotSpeak' | transloco }}</p> }
          <section class="card"><app-voice-quick-check [live]="live()" [disabled]="cannotSpeak()" (refused)="testRefused($event)" /></section>
          <section class="card">
            <app-voice-situations #tryText [live]="live()" [language]="language()" [disabled]="cannotSpeak()" [readOnly]="readOnly()"
              (edited)="patch({test: $event})" (refused)="testRefused($event)" />
          </section>
          <section class="card"><app-voice-talk-test [live]="tryText.known()" [disabled]="cannotSpeak()" (refused)="testRefused($event)" /></section>
        </aside>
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
    .warn { margin: 0; padding: 0.5rem 0.75rem; border-radius: var(--radius-control); background: var(--warning-tint); font-size: 0.875rem; }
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
    .tests { display: grid; gap: 1rem; margin-top: 1rem; }
    .tests .card { margin: 0; }
    .notYet { margin: 0; color: var(--text-secondary); font-size: 0.875rem; }
    /* The tests stay in view beside the settings, which are longer than a screen. */
    @media (width >= 1200px) {
      :host(.beside) { --editor-width: 1320px; }
      :host(.beside) .editor { display: grid; grid-template-columns: minmax(0, 1fr) minmax(18rem, 24rem); gap: 1rem; align-items: start; }
      .tests { margin-top: 0; position: sticky; top: 5.5rem; max-height: calc(100dvh - 6.5rem); overflow-y: auto; }
    }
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
  private readonly viewMode = inject(ViewModeService);
  /** Router state is only readable during construction. */
  private readonly duplicateOf = (this.router.getCurrentNavigation()?.extras.state as VoiceEditorNavigationState | undefined)?.duplicateOf;
  private readonly uid = this.route.snapshot.paramMap.get('uid');
  private choicesRead?: Subscription;

  readonly item = signal<VoiceItem | null>(null);
  readonly value = signal<VoiceFormValue>(emptyVoice(ACCOUNT_ME));
  readonly loading = signal(false);
  readonly saving = signal(false);
  readonly saved = signal(false);
  readonly conflict = signal(false);
  readonly error = signal('');
  readonly fieldErrors = signal<VoiceErrors>({});
  /** What a pipeline of one's own can be made of; null until it is read. */
  readonly choices = signal<VoiceChoices | null>(null);
  readonly choicesFailed = signal(false);
  /** What the server says is wrong with the voice as it is stored. */
  private readonly stored = signal<string[]>([]);
  /** What names this voice; null when it is not stored, or the server does not say. */
  readonly uses = signal<VoiceUse[] | null>(null);
  private readonly details = signal<VoiceDetails | null>(null);
  /** Everybody may use the stored voice. */
  readonly shared = computed(() => !!this.details()?.shared);
  readonly pendingDelete = signal<VoiceToDelete | null>(null);

  protected readonly bases = VOICE_BASES;
  protected readonly scopeOptions = injectScopeOptions(() => this.item()?.resource.metadata.scope).options;
  protected readonly scopeKey = computed(() => `${this.value().scope.kind}/${this.value().scope.name}`);
  /** An admin to the server too: to it, one who views SRW as a user is a user. */
  private readonly admin = computed(() => !!this.users.currentUser()?.is_admin && this.viewMode.effectiveMode() === 'all');
  readonly readOnly = computed(() => {
    const item = this.item();
    if (!item || !this.shared()) return !!item && !canEditItem(item, this.users.currentUser());
    // What everybody uses is an admin's to change, whoever made it.
    return !this.admin() || !!item.installationManaged || !!item.managedBy;
  });
  /** The stored voice with a switch to share it: an admin's, and its owner's to take that back.
   *  One that stands in the shared place says so by its place. */
  protected readonly sharing = computed(() => {
    const [item, user] = [this.item(), this.users.currentUser()];
    if (!item?.linkedId || !this.details() || item.installationManaged || item.managedBy || item.resource.metadata.scope.kind === 'Catalog') return null;
    return this.admin() || (this.shared() && this.details()!.owner === user?.id) ? item.linkedId : null;
  });
  /** The texts leave no room for a talk with the talking model that is chosen. */
  private readonly tooLong = computed(() => {
    const [choices, {kind, engines, prompt}] = [this.choices(), this.value()];
    return choices && kind === 'stages' ? noRoom(choices, engines.stages, prompt) : null;
  });

  /** The voice as it stands in the form, for the tests beside it. */
  readonly live = computed(() => liveOf(this.value()));
  protected readonly language = computed(() => languageOf(this.live(), this.choices()));
  /** The form knows that nothing can speak with this voice yet. */
  readonly cannotSpeak = computed(() => {
    const [{kind, engines}, choices] = [this.value(), this.choices()];
    if (kind !== 'stages') return !kind || !engines[kind].model;
    return !!choices && Object.keys(draftProblems(choices, engines.stages)).length > 0;
  });

  ngOnInit(): void {
    this.models.load();
    this.loadChoices();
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

  /** Read in the template, so that it follows the language. */
  protected room(): string {
    const found = this.tooLong();
    if (!found) return '';
    const numbers = new Intl.NumberFormat(this.transloco.getActiveLang());
    return this.transloco.translate('voicePipelines.room', {
      needed: numbers.format(found.needed), window: numbers.format(found.window), model: found.model,
    });
  }

  /** What is wrong with the texts: of the form as it is, else what the server says of the stored voice. */
  protected warnings(): string[] {
    const room = this.room();
    return room ? [room] : this.stored();
  }

  /** The models a person may use can depend on the project the voice is for. */
  loadChoices(): void {
    this.choicesFailed.set(false);
    this.choicesRead?.unsubscribe();
    this.choicesRead = this.api.getVoiceChoices(projectsOf(this.value().scope)).subscribe({
      next: (choices) => this.choices.set(choices),
      error: () => this.choicesFailed.set(true),
    });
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
        if (item.resource.metadata.scope.kind === 'Project') this.loadChoices();
        this.loadDetails();
      },
      error: (error) => {
        this.loading.set(false);
        this.error.set(this.detail(error) ?? this.transloco.translate('voicePipelines.errors.loadFailed'));
      },
    });
  }

  /** What names the voice, and what the server says is wrong with it. A manifest's answer has neither. */
  private loadDetails(): void {
    const id = this.item()?.linkedId;
    if (!id) return;
    const before = this.value();
    this.api.getVoiceDetails(id).subscribe({
      next: (details) => {
        this.details.set(details);
        this.uses.set(details.uses);
        if (this.value() === before) this.stored.set(details.warnings);
      },
      error: () => this.uses.set(null),
    });
  }

  protected sharingChanged({shared, version}: {shared: boolean; version: number | null}): void {
    this.details.update((details) => details && {...details, shared});
    if (version !== null) this.item.update((item) => item && {...item, resourceVersion: version});
  }

  /** A model of this kind is missing. Not said before the models are read. */
  protected missing(base: VoiceBase): boolean {
    return !this.models.loading() && !voicesOf(base, this.models.liveVoiceModels()).length;
  }

  choose(base: VoiceBase): void {
    const kind = base === 'pipeline' ? pipelineKind(this.value(), this.choices()) : base;
    this.patch(withKind(this.value(), kind, this.models.liveVoiceModels(), voiceLanguage(this.transloco)));
  }

  /** Changes the form; the refusals of the changed fields no longer hold. */
  patch(change: Partial<VoiceFormValue>): void {
    const before = this.value();
    const after = {...before, ...change};
    this.value.set(after);
    this.saved.set(false);
    this.stored.set([]);
    this.fieldErrors.update((errors) => standingErrors(errors, before, after));
  }

  protected setScope(key: string | null): void {
    const option = this.scopeOptions().find((o) => o.key === key);
    if (!option) return;
    this.patch({scope: {...option.scope}});
    this.loadChoices();
  }

  save(): void {
    if (this.saving()) return;
    this.error.set('');
    this.saved.set(false);
    this.conflict.set(false);
    const item = this.item();
    const document = toVoice(this.value(), item?.resource);
    const wrong = this.wrong();
    if (Object.keys(wrong).length) return this.refuse(wrong);
    this.fieldErrors.set({});

    this.saving.set(true);
    this.api.applyManifest(document, item ? {[expectedVersionKey(item.resource)]: item.resourceVersion} : undefined).subscribe({
      next: ({resources: [stored]}) => {
        this.saving.set(false);
        if (item) {
          this.item.set({...item, resource: document, resourceVersion: stored?.resourceVersion ?? item.resourceVersion});
          this.saved.set(true);
          this.loadDetails();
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
    if (refusal && this.drawn().has(refusal.path)) this.refuse({[refusal.path]: this.refusalText(refusal)});
    else this.error.set(detail ?? this.transloco.translate('voicePipelines.errors.saveFailed'));
  }

  /** What a test was refused for stands at its field too, if the form has one. The test shows it itself. */
  testRefused({field, message}: {field: string; message: string}): void {
    const refusal = fieldRefusal(`${field}: ${message}`);
    if (refusal && this.drawn().has(refusal.path)) this.refuse({...this.fieldErrors(), [refusal.path]: this.refusalText(refusal)});
  }

  /** What stands in the way of a save, as far as the form knows it. */
  private wrong(): VoiceErrors {
    const {displayName, kind, engines} = this.value();
    const errors: VoiceErrors = {};
    if (!displayName.trim()) errors['name'] = this.transloco.translate('voicePipelines.errors.name');
    if (kind !== 'stages') {
      if (!kind || !engines[kind].model) errors['model'] = this.transloco.translate('voicePipelines.errors.model');
      return errors;
    }
    const choices = this.choices();
    for (const [path, problem] of Object.entries(choices ? draftProblems(choices, engines.stages) : {})) {
      errors[path] = problemText(this.transloco, problem);
    }
    return errors;
  }

  /** The fields that can show a refusal. */
  private drawn(): Set<string> {
    const {kind, engines} = this.value();
    const choices = this.choices();
    if (kind !== 'stages') return new Set(['name', 'prompt', 'model', 'voice', 'voice_label', 'speech_eagerness']);
    return new Set(['name', 'prompt', ...(choices ? drawnPaths(choices, engines.stages) : [])]);
  }

  private refusalText({message, line}: {message: string; line?: number}): string {
    return line ? this.transloco.translate('voicePipelines.problem.line', {line, problem: message}) : message;
  }

  private nameTaken(): void {
    this.refuse({name: this.transloco.translate('voicePipelines.errors.nameTaken')});
  }

  private refuse(errors: VoiceErrors): void {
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
