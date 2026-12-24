import {ChangeDetectionStrategy, Component, DestroyRef, computed, inject, input, linkedSignal, output, signal} from '@angular/core';
import {takeUntilDestroyed, toObservable, toSignal} from '@angular/core/rxjs-interop';
import {TranslocoPipe, TranslocoService} from '@jsverse/transloco';
import {concat, map, of, switchMap} from 'rxjs';
import {TTS_VOICE_CUSTOM, accountVoiceLabel, voiceOptionLabel} from '../../core/models/tts-voices';
import {VoiceModel, VoiceStageEngine} from '../../core/models/voice.model';
import {ApiService} from '../../core/services/api.service';
import {AppButtonComponent} from '../../ui/button';
import {AppFormFieldComponent} from '../../ui/form-field';
import {AppIconComponent} from '../../ui/icon';
import {AppInputComponent} from '../../ui/input';
import {AppSelectComponent} from '../../ui/select';
import {ELEVENLABS, VoiceErrors, knownVoices} from './voice-stages';

let nextId = 0;

/** How long a voice's label may be (`shared/live_voice/schema.py::NAME`). */
const MAX_NAME = 200;

interface ListedVoice {
  id: string;
  label: string;
  cloned?: boolean;
  sample?: string | null;
}

/**
 * The voice of a speaking model: from a list where its provider has one, else
 * by the name its server knows. A voice of an ElevenLabs account has an id that
 * tells nobody anything, so its name is stored beside it.
 */
@Component({
  selector: 'app-voice-picker',
  standalone: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [TranslocoPipe, AppButtonComponent, AppFormFieldComponent, AppIconComponent, AppInputComponent, AppSelectComponent],
  template: `
    @if (voices(); as listed) {
      @if (listed.length) {
        <app-form-field [forId]="id" [label]="'voicePipelines.voices.label' | transloco" [error]="errors()['tts.voice'] ?? ''">
          <app-select [inputId]="id" [value]="typed() ? custom : voice()" [invalid]="!!errors()['tts.voice']" [disabled]="readOnly()"
            (changed)="choose($event)">
            <option value="">{{ unset() }}</option>
            @for (v of listed; track v.id) {
              <option [value]="v.id">{{ v.cloned ? ('voicePipelines.voices.cloned' | transloco: {name: v.label}) : v.label }}</option>
            }
            @if (unlisted(); as name) { <option [value]="voice()">{{ 'voicePipelines.voices.unlisted' | transloco: {name} }}</option> }
            <option [value]="custom">{{ 'voicePipelines.voices.other' | transloco }}</option>
          </app-select>
        </app-form-field>
        @if (speaking(); as v) {
          @if (v.sample) {
            <div>
              <app-button variant="secondary" size="sm" (clicked)="play(v.sample)">
                <app-icon size="sm">play_arrow</app-icon> {{ 'voicePipelines.voices.sample' | transloco }}
              </app-button>
            </div>
            <p class="note" role="status" [hidden]="!silent()">{{ silent() ? ('voicePipelines.voices.sampleFailed' | transloco) : '' }}</p>
          }
          @if (v.cloned) { <p class="consent">{{ 'voicePipelines.voices.consent' | transloco }}</p> }
        }
      } @else if (account()) {
        <p class="note">{{ 'voicePipelines.voices.failed' | transloco }}</p>
      }
      @if (typed() || !listed.length) {
        <div class="row">
          <app-form-field [forId]="id + '-name'" [label]="'voicePipelines.voices.label' | transloco" [hint]="'voicePipelines.voices.typed' | transloco"
            [error]="listed.length ? '' : (errors()['tts.voice'] ?? '')">
            <app-input [inputId]="id + '-name'" [value]="voice()" [maxLength]="max" [disabled]="readOnly()" [placeholder]="unset()"
              [invalid]="!listed.length && !!errors()['tts.voice']" (valueChange)="name({voice: $event})" />
          </app-form-field>
          <app-form-field [forId]="id + '-label'" [label]="'voicePipelines.form.voiceLabel' | transloco" [optional]="'voicePipelines.form.optional' | transloco"
            [hint]="'voicePipelines.form.voiceLabelHint' | transloco" [error]="errors()['tts.voice_label'] ?? ''">
            <app-input [inputId]="id + '-label'" [value]="value().voice_label ?? ''" [maxLength]="max" [disabled]="readOnly()"
              [invalid]="!!errors()['tts.voice_label']" (valueChange)="name({voice_label: $event})" />
          </app-form-field>
        </div>
      }
    } @else {
      <p class="note" role="status">{{ 'voicePipelines.voices.loading' | transloco }}</p>
    }
  `,
  styles: [`
    :host { display: flex; flex-direction: column; gap: 0.5rem; min-width: 0; }
    p { margin: 0; font-size: 0.875rem; color: var(--text-secondary); }
    .consent { padding: 0.5rem 0.75rem; border-radius: var(--radius-control); background: var(--warning-tint); color: var(--text-primary); }
    .row { display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); gap: 0.75rem 1rem; align-items: start; }
    @media (width <= 768px) { .row { grid-template-columns: minmax(0, 1fr); } }
  `],
})
export class VoicePickerComponent {
  private readonly api = inject(ApiService);
  private readonly transloco = inject(TranslocoService);

  readonly model = input.required<VoiceModel>();
  readonly value = input.required<VoiceStageEngine>();
  /** Whose grants count for what a person may use. */
  readonly projects = input<readonly string[]>([]);
  readonly readOnly = input(false);
  readonly errors = input<VoiceErrors>({});
  /** The voice and what people call it; undefined for "not set". */
  readonly changed = output<Pick<VoiceStageEngine, 'voice' | 'voice_label'>>();

  protected readonly custom = TTS_VOICE_CUSTOM;
  protected readonly max = MAX_NAME;
  protected readonly id = `srw-voice-picker-${nextId++}`;
  /** The sample did not play. */
  protected readonly silent = signal(false);
  private audio: HTMLAudioElement | null = null;

  protected readonly account = computed(() => this.model().format === ELEVENLABS);
  private readonly modelId = computed(() => this.model().model);
  /** Undefined while they are read. */
  protected readonly voices = toSignal(toObservable(this.modelId).pipe(switchMap((model) => this.list(model))));
  protected readonly voice = computed(() => this.value().voice ?? '');
  /** The voice is typed and not chosen, until another model is there. */
  protected readonly typed = linkedSignal({source: this.modelId, computation: () => false});
  protected readonly unlisted = computed(() => {
    const voice = this.voice();
    const known = this.voices()?.some(({id}) => id === voice);
    return voice && !known ? this.value().voice_label || voice : null;
  });
  /** The listed voice that speaks: the chosen one, else the model's. */
  protected readonly speaking = computed(() => {
    const id = this.voice() || this.model().defaults['voice'];
    return this.voices()?.find((voice) => voice.id === id) ?? null;
  });

  constructor() {
    inject(DestroyRef).onDestroy(() => this.audio?.pause());
    toObservable(this.modelId).pipe(takeUntilDestroyed()).subscribe(() => this.audio?.pause());
  }

  /** What "not set" means here. Read in the template, so that it follows the language. */
  protected unset(): string {
    const voice = this.model().defaults['voice'];
    if (!voice) return this.transloco.translate(this.account() ? 'voicePipelines.form.choose' : 'voicePipelines.setting.notSet');
    const known = this.voices()?.find(({id}) => id === voice);
    return this.transloco.translate('voicePipelines.setting.notSetCounts', {value: known?.label ?? voice});
  }

  protected choose(id: string | null): void {
    this.silent.set(false);
    this.audio?.pause();
    this.typed.set(id === TTS_VOICE_CUSTOM);
    if (id === TTS_VOICE_CUSTOM) return;
    const listed = this.voices()?.find((voice) => voice.id === id);
    const label = listed && listed.label !== id && this.account() ? listed.label.slice(0, MAX_NAME).trim() : undefined;
    this.changed.emit({voice: id || undefined, voice_label: label});
  }

  protected name(change: Pick<VoiceStageEngine, 'voice' | 'voice_label'>): void {
    const {voice, voice_label} = {...this.value(), ...change};
    this.changed.emit({voice: voice || undefined, voice_label: voice_label || undefined});
  }

  protected play(url: string): void {
    this.audio?.pause();
    this.silent.set(false);
    const audio = new Audio(url);
    this.audio = audio;
    // `pause()` before it began also refuses the promise: then another one was chosen.
    audio.play().catch(() => this.audio === audio && !audio.paused && this.silent.set(true));
  }

  private list(id: string) {
    const model = this.model();
    if (model.format !== ELEVENLABS) {
      return of(knownVoices(model).map((voice): ListedVoice => ({id: voice, label: voiceOptionLabel(id, voice)})));
    }
    const read = this.api.listTtsVoices(id, this.projects()).pipe(map(({voices}) => voices.map((voice): ListedVoice => (
      {id: voice.id, label: accountVoiceLabel(voice), cloned: voice.cloned, sample: voice.preview_url}))));
    return concat(of(undefined), read);
  }
}
