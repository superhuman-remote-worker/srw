import {ChangeDetectionStrategy, Component, computed, inject, input, output} from '@angular/core';
import {TranslocoPipe, TranslocoService} from '@jsverse/transloco';
import {SpeechEagerness, VoiceChoices, VoiceEngine} from '../../core/models/voice.model';
import {ModelService} from '../../core/services/model.service';
import {AppButtonComponent} from '../../ui/button';
import {AppFormFieldComponent} from '../../ui/form-field';
import {AppInputComponent} from '../../ui/input';
import {AppRadioComponent, AppRadioGroupComponent} from '../../ui/radio-group';
import {AppSelectComponent} from '../../ui/select';
import {AppSpinnerComponent} from '../../ui/spinner';
import {
  PIPELINE_KINDS, VOICE_BASES, VoiceBase, VoiceFormValue, VoiceKind, baseOf, pipelineKind, projectsOf, voicesOf, withKind,
} from './voice-pipeline-utils';
import {VoiceDraft, VoiceErrors} from './voice-stages';
import {VoiceStagesComponent} from './voice-stages.component';
import {voiceLanguage} from './voice-texts';

let nextId = 0;

/**
 * What a voice is made of. Each kind has a block of its own below the switch,
 * and the ones not shown keep what somebody entered.
 */
@Component({
  selector: 'app-voice-engine',
  standalone: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [
    TranslocoPipe, AppButtonComponent, AppFormFieldComponent, AppInputComponent, AppRadioComponent, AppRadioGroupComponent,
    AppSelectComponent, AppSpinnerComponent, VoiceStagesComponent,
  ],
  template: `
    @if (value().kind; as kind) {
      <app-radio-group orientation="vertical" [attr.aria-label]="'voicePipelines.kind.label' | transloco" [disabled]="readOnly()"
        [value]="base()" (valueChange)="chooseBase($event)">
        @for (b of bases; track b) {
          <app-radio [value]="b">{{ 'voicePipelines.kind.' + b + '.title' | transloco }}</app-radio>
        }
      </app-radio-group>
      <p class="what">{{ 'voicePipelines.kind.' + base() + '.what' | transloco }}</p>

      @if (base() === 'pipeline') {
        <h3 [id]="id('source')">{{ 'voicePipelines.kind.pipeline.source.label' | transloco }}</h3>
        <app-radio-group orientation="vertical" [attr.aria-labelledby]="id('source')" [disabled]="readOnly()"
          [value]="kind" (valueChange)="choose($event)">
          @for (k of pipelines; track k) {
            <app-radio [value]="k">{{ 'voicePipelines.kind.pipeline.source.' + k | transloco }}</app-radio>
          }
        </app-radio-group>
        <p class="what">{{ 'voicePipelines.kind.pipeline.source.' + kind + 'What' | transloco }}</p>
      }

      @if (kind === 'stages') {
        @if (choices(); as given) {
          <app-voice-stages [choices]="given" [engine]="value().engines.stages" [readOnly]="readOnly()" [errors]="errors()" [room]="room()"
            [projects]="projects()" (changed)="setStages($event)" />
        } @else if (choicesFailed()) {
          <p class="missing" role="alert">
            {{ 'voicePipelines.own.failed' | transloco }}
            <app-button variant="secondary" size="sm" (clicked)="retry.emit()">{{ 'voicePipelines.own.retry' | transloco }}</app-button>
          </p>
        } @else { <app-spinner /> }
      } @else if (nothing()) {
        <p class="missing" role="status">{{ 'voicePipelines.kind.' + base() + '.missing' | transloco }}</p>
        @if (errors()['model']; as refusal) { <p class="refused" role="alert">{{ refusal }}</p> }
      } @else {
        <app-form-field [forId]="id('model')" [required]="true" [error]="errors()['model'] ?? ''"
          [label]="(kind === 'installed' ? 'voicePipelines.form.installed' : 'voicePipelines.form.model') | transloco">
          <app-select [inputId]="id('model')" [value]="model()" [invalid]="!!errors()['model']" [disabled]="readOnly()" (changed)="set({model: $event ?? ''})">
            <option value="">{{ 'voicePipelines.form.choose' | transloco }}</option>
            @for (m of offered(); track m.id) { <option [value]="m.id">{{ m.label }}</option> }
            @if (unlisted(); as id) { <option [value]="id">{{ 'common.modelNotAvailable' | transloco: {model: id} }}</option> }
          </app-select>
        </app-form-field>
      }

      @if (kind === 'gpt-live') {
        <div class="row">
          <app-form-field [forId]="id('voice')" [label]="'voicePipelines.form.voice' | transloco"
            [optional]="'voicePipelines.form.optional' | transloco" [hint]="'voicePipelines.form.voiceHint' | transloco"
            [error]="errors()['voice'] ?? ''">
            <app-input [inputId]="id('voice')" [value]="engine().voice ?? ''" [placeholder]="readOnly() ? '' : 'marin'" [invalid]="!!errors()['voice']" [disabled]="readOnly()"
              (valueChange)="set({voice: $event})" />
          </app-form-field>
          <app-form-field [forId]="id('label')" [label]="'voicePipelines.form.voiceLabel' | transloco"
            [optional]="'voicePipelines.form.optional' | transloco" [hint]="'voicePipelines.form.voiceLabelHint' | transloco"
            [error]="errors()['voice_label'] ?? ''">
            <app-input [inputId]="id('label')" [value]="engine().voice_label ?? ''" [invalid]="!!errors()['voice_label']" [disabled]="readOnly()"
              [placeholder]="readOnly() ? '' : ('voicePipelines.form.voiceLabelPlaceholder' | transloco)" (valueChange)="set({voice_label: $event})" />
          </app-form-field>
        </div>
        <app-form-field [forId]="id('eagerness')" [label]="'voicePipelines.form.eagerness' | transloco"
          [error]="errors()['speech_eagerness'] ?? ''">
          <app-select [inputId]="id('eagerness')" [value]="engine().speech_eagerness ?? ''" [invalid]="!!errors()['speech_eagerness']" [disabled]="readOnly()"
            (changed)="set({speech_eagerness: eagernessOf($event)})">
            <option value="">{{ 'voicePipelines.form.eagernessOption.default' | transloco }}</option>
            @for (level of eagerness; track level) {
              <option [value]="level">{{ 'voicePipelines.form.eagernessOption.' + level | transloco }}</option>
            }
          </app-select>
        </app-form-field>
      }
    }
  `,
  styles: [`
    :host { display: flex; flex-direction: column; gap: 0.75rem; }
    h3 { margin: 0.25rem 0 0; font-size: 0.875rem; }
    .what, .missing { margin: 0; font-size: 0.875rem; color: var(--text-secondary); }
    .refused { margin: 0; font-size: 0.875rem; color: var(--danger); }
    .missing { padding: 0.5rem 0.75rem; border-radius: var(--radius-control); background: var(--warning-tint); color: var(--text-primary); }
    .row { display: flex; gap: 1rem; align-items: flex-start; }
    .row > * { flex: 1; min-width: 0; }
    @media (width <= 768px) { .row { flex-direction: column; } .row > * { width: 100%; } }
  `],
})
export class VoiceEngineComponent {
  private readonly models = inject(ModelService);
  private readonly transloco = inject(TranslocoService);

  readonly value = input.required<VoiceFormValue>();
  readonly readOnly = input(false);
  readonly errors = input<VoiceErrors>({});
  /** What a pipeline of one's own can be made of; null until it is read. */
  readonly choices = input<VoiceChoices | null>(null);
  readonly choicesFailed = input(false);
  /** That the texts leave no room for a talk with the talking model. */
  readonly room = input('');
  readonly changed = output<Pick<VoiceFormValue, 'kind' | 'engines'>>();
  /** Read the choices again. */
  readonly retry = output<void>();

  protected readonly bases = VOICE_BASES;
  protected readonly pipelines = PIPELINE_KINDS;
  protected readonly eagerness: readonly SpeechEagerness[] = ['low', 'medium', 'high'];
  private readonly formId = `srw-voice-engine-${nextId++}`;

  protected readonly projects = computed(() => projectsOf(this.value().scope));
  protected readonly base = computed(() => baseOf(this.value().kind ?? 'stages'));
  /** The settings of a voice of one model. */
  protected readonly engine = computed<Partial<VoiceEngine>>(() => {
    const {kind, engines} = this.value();
    return kind && kind !== 'stages' ? engines[kind] : {};
  });
  protected readonly model = computed(() => this.engine().model ?? '');
  protected readonly offered = computed(() => voicesOf(this.base(), this.models.liveVoiceModels()));
  protected readonly nothing = computed(() => !this.models.loading() && !this.offered().length && !this.model());
  /** A stored model that is off or not open to this person: shown, so that the select does not lie. */
  protected readonly unlisted = computed(() => {
    const id = this.model();
    return id && !this.models.loading() && !this.offered().some((m) => m.id === id) ? id : null;
  });

  protected id(field: string): string {
    return `${this.formId}-${field}`;
  }

  protected chooseBase(base: VoiceBase | null): void {
    if (base) this.choose(base === 'pipeline' ? pipelineKind(this.value(), this.choices()) : base);
  }

  protected choose(kind: VoiceKind | null): void {
    if (kind) this.changed.emit(withKind(this.value(), kind, this.models.liveVoiceModels(), voiceLanguage(this.transloco)));
  }

  protected setStages(stages: VoiceDraft): void {
    const {kind, engines} = this.value();
    this.changed.emit({kind, engines: {...engines, stages}});
  }

  protected set(change: Partial<VoiceEngine>): void {
    const {kind, engines} = this.value();
    if (kind && kind !== 'stages') this.changed.emit({kind, engines: {...engines, [kind]: {...engines[kind], ...change}}});
  }

  protected eagernessOf(value: string | null): SpeechEagerness | undefined {
    return this.eagerness.find((level) => level === value);
  }
}
