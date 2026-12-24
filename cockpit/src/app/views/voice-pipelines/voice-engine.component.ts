import {ChangeDetectionStrategy, Component, computed, inject, input, output} from '@angular/core';
import {TranslocoPipe} from '@jsverse/transloco';
import {SpeechEagerness, VoiceEngine} from '../../core/models/voice.model';
import {ModelService} from '../../core/services/model.service';
import {AppFormFieldComponent} from '../../ui/form-field';
import {AppInputComponent} from '../../ui/input';
import {AppRadioComponent, AppRadioGroupComponent} from '../../ui/radio-group';
import {AppSelectComponent} from '../../ui/select';
import {VOICE_KINDS, VoiceField, VoiceFormValue, VoiceKind, voicesOf, withKind} from './voice-pipeline-utils';

let nextId = 0;

/**
 * What a voice is made of. Each kind has a block of its own below the switch;
 * `browser_live_talk.md` §4.11 gives the pipeline three stages (recognition,
 * talking model, voice), which take the place of the installed voice's select.
 */
@Component({
  selector: 'app-voice-engine',
  standalone: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [
    TranslocoPipe, AppFormFieldComponent, AppInputComponent, AppRadioComponent, AppRadioGroupComponent, AppSelectComponent,
  ],
  template: `
    @if (value().kind; as kind) {
      <app-radio-group orientation="vertical" [attr.aria-label]="'voicePipelines.kind.label' | transloco" [disabled]="readOnly()"
        [value]="kind" (valueChange)="choose($event)">
        @for (k of kinds; track k) {
          <app-radio [value]="k">{{ 'voicePipelines.kind.' + k + '.title' | transloco }}</app-radio>
        }
      </app-radio-group>

      <p class="what">
        {{ 'voicePipelines.kind.' + kind + '.what' | transloco }}
        @if (kind === 'pipeline') { {{ 'voicePipelines.kind.pipeline.later' | transloco }} }
      </p>

      @if (nothing()) {
        <p class="missing" role="status">{{ 'voicePipelines.kind.' + kind + '.missing' | transloco }}</p>
        @if (errors().model; as refusal) { <p class="refused" role="alert">{{ refusal }}</p> }
      } @else {
        <app-form-field [forId]="id('model')" [required]="true" [error]="errors().model ?? ''"
          [label]="(kind === 'pipeline' ? 'voicePipelines.form.installed' : 'voicePipelines.form.model') | transloco">
          <app-select [inputId]="id('model')" [value]="model()" [invalid]="!!errors().model" [disabled]="readOnly()" (changed)="set({model: $event ?? ''})">
            <option value="">{{ 'voicePipelines.form.choose' | transloco }}</option>
            @for (m of choices(); track m.id) { <option [value]="m.id">{{ m.label }}</option> }
            @if (unlisted(); as id) { <option [value]="id">{{ 'common.modelNotAvailable' | transloco: {model: id} }}</option> }
          </app-select>
        </app-form-field>
      }

      @if (kind === 'gpt-live') {
        <div class="row">
          <app-form-field [forId]="id('voice')" [label]="'voicePipelines.form.voice' | transloco"
            [optional]="'voicePipelines.form.optional' | transloco" [hint]="'voicePipelines.form.voiceHint' | transloco"
            [error]="errors().voice ?? ''">
            <app-input [inputId]="id('voice')" [value]="engine().voice ?? ''" [placeholder]="readOnly() ? '' : 'marin'" [invalid]="!!errors().voice" [disabled]="readOnly()"
              (valueChange)="set({voice: $event})" />
          </app-form-field>
          <app-form-field [forId]="id('label')" [label]="'voicePipelines.form.voiceLabel' | transloco"
            [optional]="'voicePipelines.form.optional' | transloco" [hint]="'voicePipelines.form.voiceLabelHint' | transloco"
            [error]="errors().voice_label ?? ''">
            <app-input [inputId]="id('label')" [value]="engine().voice_label ?? ''" [invalid]="!!errors().voice_label" [disabled]="readOnly()"
              [placeholder]="readOnly() ? '' : ('voicePipelines.form.voiceLabelPlaceholder' | transloco)" (valueChange)="set({voice_label: $event})" />
          </app-form-field>
        </div>
        <app-form-field [forId]="id('eagerness')" [label]="'voicePipelines.form.eagerness' | transloco"
          [error]="errors().speech_eagerness ?? ''">
          <app-select [inputId]="id('eagerness')" [value]="engine().speech_eagerness ?? ''" [invalid]="!!errors().speech_eagerness" [disabled]="readOnly()"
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

  readonly value = input.required<VoiceFormValue>();
  readonly readOnly = input(false);
  readonly errors = input<Partial<Record<VoiceField, string>>>({});
  readonly changed = output<Pick<VoiceFormValue, 'kind' | 'engines'>>();

  protected readonly kinds = VOICE_KINDS;
  protected readonly eagerness: readonly SpeechEagerness[] = ['low', 'medium', 'high'];
  private readonly formId = `srw-voice-engine-${nextId++}`;

  protected readonly engine = computed<Partial<VoiceEngine>>(() => {
    const {kind, engines} = this.value();
    return kind ? engines[kind] : {};
  });
  protected readonly model = computed(() => this.engine().model ?? '');
  protected readonly choices = computed(() => {
    const kind = this.value().kind;
    return kind ? voicesOf(kind, this.models.liveVoiceModels()) : [];
  });
  protected readonly nothing = computed(() => !this.models.loading() && !this.choices().length && !this.model());
  /** A stored model that is off or not open to this person: shown, so that the select does not lie. */
  protected readonly unlisted = computed(() => {
    const id = this.model();
    return id && !this.models.loading() && !this.choices().some((m) => m.id === id) ? id : null;
  });

  protected id(field: string): string {
    return `${this.formId}-${field}`;
  }

  protected choose(kind: VoiceKind | null): void {
    if (kind) this.changed.emit(withKind(this.value(), kind, this.models.liveVoiceModels()));
  }

  protected set(change: Partial<VoiceEngine>): void {
    const {kind, engines} = this.value();
    if (kind) this.changed.emit({kind, engines: {...engines, [kind]: {...engines[kind], ...change}}});
  }

  protected eagernessOf(value: string | null): SpeechEagerness | undefined {
    return this.eagerness.find((level) => level === value);
  }
}
