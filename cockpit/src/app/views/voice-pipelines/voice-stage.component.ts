import {ChangeDetectionStrategy, Component, computed, inject, input, linkedSignal, output} from '@angular/core';
import {TranslocoPipe, TranslocoService} from '@jsverse/transloco';
import {VoiceChoices, VoiceStage, VoiceStageEngine} from '../../core/models/voice.model';
import {AppButtonComponent} from '../../ui/button';
import {AppExpanderComponent} from '../../ui/expander';
import {AppFormFieldComponent} from '../../ui/form-field';
import {AppSelectComponent} from '../../ui/select';
import {VoicePickerComponent} from './voice-picker.component';
import {VoiceSettingsComponent} from './voice-settings.component';
import {ELEVENLABS, VoiceDraft, VoiceErrors, modelOf, refusedAmong, stageSettings, valueAt} from './voice-stages';

let nextId = 0;

/**
 * One of the three models of a voice pipeline: which one, what is good to know
 * about it, and its settings.
 */
@Component({
  selector: 'app-voice-stage',
  standalone: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [
    TranslocoPipe, AppButtonComponent, AppExpanderComponent, AppFormFieldComponent, AppSelectComponent, VoicePickerComponent,
    VoiceSettingsComponent,
  ],
  template: `
    <div>
      <h3>{{ 'voicePipelines.stage.' + stage() + '.title' | transloco }}</h3>
      <p>{{ 'voicePipelines.stage.' + stage() + '.what' | transloco }}</p>
    </div>

    <app-form-field [forId]="id" [required]="true" [label]="'voicePipelines.stage.model' | transloco" [error]="errors()[stage() + '.model'] ?? ''">
      <app-select [inputId]="id" [value]="chosen()" [invalid]="!!errors()[stage() + '.model']" [disabled]="readOnly()"
        (changed)="$event && modelChanged.emit($event)">
        <option value="" disabled>{{ 'voicePipelines.form.choose' | transloco }}</option>
        @for (m of models(); track m.model) {
          <option [value]="m.model" [disabled]="!!m.problem && m.model !== chosen()">
            {{ m.problem ? ('voicePipelines.stage.cannotChoose' | transloco: {label: m.label}) : m.label }}
          </option>
        }
        @if (unlisted()) { <option [value]="chosen()">{{ 'common.modelNotAvailable' | transloco: {model: chosen()} }}</option> }
      </app-select>
    </app-form-field>

    <div role="status" [hidden]="!reset()">
      @if (reset(); as was) {
        <p class="notice">
          {{ (was.count === 1 ? 'voicePipelines.stage.resetOne' : 'voicePipelines.stage.reset') | transloco: {n: was.count, model: was.model} }}
          <app-button variant="secondary" size="sm" (clicked)="undone.emit()">{{ 'voicePipelines.undo' | transloco }}</app-button>
        </p>
      }
    </div>

    @if (unlisted()) { <p class="warn">{{ 'voicePipelines.stage.unlisted' | transloco }}</p> }
    @if (model()?.problem; as problem) { <p class="warn">{{ problem }}</p> }
    @if (!usable()) { <p class="warn">{{ 'voicePipelines.stage.nothing' | transloco }}</p> }
    @if (room()) { <p class="warn">{{ room() }}</p> }

    @if (model(); as m) {
      @if (m.outside !== null || m.context_window || hidden().length) {
        <ul>
          @if (m.outside) { <li>{{ 'voicePipelines.stage.' + stage() + '.outside' | transloco }}</li> }
          @else if (m.outside === false) { <li>{{ 'voicePipelines.stage.inside' | transloco }}</li> }
          @if (m.context_window; as tokens) { <li>{{ 'voicePipelines.stage.window' | transloco: {tokens: number(tokens)} }}</li> }
          @for (line of notTaken(); track line.why) {
            @if (line.names.length) { <li>{{ 'voicePipelines.stage.' + line.why | transloco: {names: names(line.names)} }}</li> }
          }
        </ul>
      }
    }
    @if (unchoosable(); as rows) {
      <details>
        <summary>{{ 'voicePipelines.stage.unchoosable' | transloco: {count: rows.length} }}</summary>
        <dl>
          @for (m of rows; track m.model) { <dt>{{ m.label }}</dt> <dd>{{ m.problem }}</dd> }
        </dl>
      </details>
    }

    @if (model(); as m) {
      @if (stage() === 'tts' && engine().tts; as voice) {
        <app-voice-picker [model]="m" [value]="voice" [projects]="projects()" [readOnly]="readOnly()" [errors]="errors()"
          (changed)="speakWith(voice, $event)" />
      }
      @if (top().length) {
        <app-voice-settings [settings]="top()" [choices]="choices()" [engine]="engine()" [readOnly]="readOnly()" [errors]="errors()"
          (changed)="changed.emit($event)" />
      }
      @if (advanced().length) {
        <app-expander size="sm" [heading]="'voicePipelines.stage.advanced' | transloco"
          [chip]="set() ? ('voicePipelines.stage.set' | transloco: {n: set()}) : ''" [(expanded)]="open">
          <app-voice-settings [settings]="advanced()" [choices]="choices()" [engine]="engine()" [readOnly]="readOnly()" [errors]="errors()"
            (changed)="changed.emit($event)" />
        </app-expander>
      }
      @if (top().length || advanced().length) {
        <p class="small">{{ (stage() === 'tts' && m.format === elevenlabs ? 'voicePipelines.stage.unsetVoice' : 'voicePipelines.stage.unset') | transloco }}</p>
      }
    }
  `,
  styles: [`
    :host { display: flex; flex-direction: column; gap: 0.75rem; min-width: 0; }
    h3 { margin: 0; font-size: 1rem; }
    p, ul, dl, details { margin: 0; font-size: 0.875rem; color: var(--text-secondary); overflow-wrap: anywhere; }
    .small { font-size: 0.75rem; }
    ul { padding-left: 1.125rem; }
    dt { margin-top: 0.5rem; color: var(--text-primary); }
    dd { margin: 0; }
    summary { width: fit-content; cursor: pointer; }
    summary:focus-visible { outline: 2px solid var(--accent-color); outline-offset: 2px; }
    .notice, .warn { padding: 0.5rem 0.75rem; border-radius: var(--radius-control); color: var(--text-primary); }
    .notice { background: var(--info-tint); }
    .warn { background: var(--warning-tint); }
    @media (width <= 768px) { summary { min-height: 44px; align-content: center; } }
  `],
})
export class VoiceStageComponent {
  private readonly transloco = inject(TranslocoService);

  readonly stage = input.required<VoiceStage>();
  readonly choices = input.required<VoiceChoices>();
  readonly engine = input.required<VoiceDraft>();
  readonly readOnly = input(false);
  readonly errors = input<VoiceErrors>({});
  /** The settings that went with the model before this one. */
  readonly reset = input<{count: number; model: string} | null>(null);
  /** That the texts leave no room for a talk with this model. */
  readonly room = input('');
  /** Whose grants count for what a person may use. */
  readonly projects = input<readonly string[]>([]);
  readonly modelChanged = output<string>();
  readonly undone = output<void>();
  readonly changed = output<VoiceDraft>();

  protected readonly elevenlabs = ELEVENLABS;
  protected readonly id = `srw-voice-stage-${nextId++}`;
  protected readonly models = computed(() => this.choices().stages[this.stage()].models);
  protected readonly chosen = computed(() => this.engine()[this.stage()]?.model ?? '');
  protected readonly model = computed(() => modelOf(this.choices(), this.stage(), this.engine()));
  protected readonly unlisted = computed(() => !!this.chosen() && !this.model());
  protected readonly usable = computed(() => this.models().some(({problem}) => !problem));
  protected readonly unchoosable = computed(() => {
    const rows = this.models().filter(({problem, model}) => problem && model !== this.chosen());
    return rows.length && !this.readOnly() ? rows : null;
  });
  /** What this model does not get; the form does not offer it. */
  protected readonly hidden = computed(() => this.model()?.not_taken ?? []);
  private readonly settings = computed(() => stageSettings(this.choices(), this.stage(), this.engine()));
  protected readonly notTaken = computed(() => {
    const own = new Map(this.settings().map((setting) => [setting.name, setting]));
    const stored = (name: string) => own.has(name) && valueAt(this.engine(), own.get(name)!.path) !== undefined;
    return [
      {why: 'notTaken', names: this.hidden().filter((name) => own.has(name) && !stored(name))},
      {why: 'notSent', names: this.hidden().filter(stored)},
      // One of the talk (`language`): it is set below, for the other models too.
      {why: 'notTold', names: this.hidden().filter((name) => !own.has(name))},
    ];
  });
  private readonly offered = computed(() => this.settings().filter(({name}) => !this.hidden().includes(name)));
  protected readonly top = computed(() => this.offered().filter(({advanced}) => !advanced));
  protected readonly advanced = computed(() => this.offered().filter(({advanced}) => advanced));
  protected readonly set = computed(() => this.advanced().filter(({path}) => valueAt(this.engine(), path) !== undefined).length);
  /** A refused setting must be seen. */
  protected readonly open = linkedSignal<boolean, boolean>({
    source: () => refusedAmong(this.advanced(), this.engine(), this.errors()),
    computation: (refused, before) => refused || (before?.value ?? false),
  });

  protected speakWith(before: VoiceStageEngine, voice: Pick<VoiceStageEngine, 'voice' | 'voice_label'>): void {
    const {voice: _voice, voice_label: _label, ...tts} = before;
    this.changed.emit({
      ...this.engine(), tts: {...tts, ...(voice.voice && {voice: voice.voice}), ...(voice.voice_label && {voice_label: voice.voice_label})} as VoiceStageEngine,
    });
  }

  // Read in the template, so that they follow the language.

  protected number(value: number): string {
    return new Intl.NumberFormat(this.transloco.getActiveLang()).format(value);
  }

  /** Settings by the names people read. */
  protected names(settings: readonly string[]): string {
    return settings.map((name) => {
      for (const part of [this.stage(), 'talk']) {
        const path = `voicePipelines.setting.${part}.${name}.label`;
        const label = this.transloco.translate(path);
        if (label !== path) return label;
      }
      return name;
    }).join(', ');
  }
}
