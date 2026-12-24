import {ChangeDetectionStrategy, Component, computed, input, linkedSignal, output, signal} from '@angular/core';
import {TranslocoPipe} from '@jsverse/transloco';
import {InstalledVoice, VOICE_STAGES, VoiceChoices, VoiceStage, VoiceStageEngine} from '../../core/models/voice.model';
import {AppButtonComponent} from '../../ui/button';
import {AppExpanderComponent} from '../../ui/expander';
import {AppFormFieldComponent} from '../../ui/form-field';
import {AppSelectComponent} from '../../ui/select';
import {VoiceSettingsComponent} from './voice-settings.component';
import {VoiceStageComponent} from './voice-stage.component';
import {
  VoiceDraft, VoiceErrors, VoiceSetting, copyInstalled, modelOf, ownVoices, refusedAmong, settingsSet, talkSettings, withModel,
} from './voice-stages';

let nextId = 0;

/** What went with a model, for as long as somebody can have it back. */
interface Lost {
  model: string;
  count: number;
  before: VoiceStageEngine;
}

/**
 * A voice pipeline of three models of a person's choice, and the settings of
 * the talk they have in common.
 */
@Component({
  selector: 'app-voice-stages',
  standalone: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [
    TranslocoPipe, AppButtonComponent, AppExpanderComponent, AppFormFieldComponent, AppSelectComponent, VoiceSettingsComponent,
    VoiceStageComponent,
  ],
  template: `
    @if (able() !== 'yes') { <p class="warn" role="status">{{ 'voicePipelines.own.' + able() | transloco }}</p> }

    @if (!readOnly() && copyable()) {
      <app-form-field [forId]="id" [label]="'voicePipelines.from.label' | transloco" [hint]="'voicePipelines.from.hint' | transloco">
        <app-select [inputId]="id" [value]="copied()?.id ?? ''" (changed)="copy($event)">
          <option value="" disabled>{{ 'voicePipelines.from.choose' | transloco }}</option>
          @for (v of installed(); track v.id) {
            <option [value]="v.id" [disabled]="!v.engine">{{ v.engine ? v.label : ('voicePipelines.from.cannot' | transloco: {label: v.label}) }}</option>
          }
        </app-select>
      </app-form-field>
      <div role="status" [hidden]="!copied()">
        @if (copied(); as from) {
          <div class="notice">
            <p>
              {{ 'voicePipelines.from.done' | transloco: {name: from.label} }}
              @if (untouched()) {
                <app-button variant="secondary" size="sm" (clicked)="undoCopy()">{{ 'voicePipelines.undo' | transloco }}</app-button>
              }
            </p>
            @if (from.problem) { <p>{{ from.problem }}</p> }
            @if (from.not_copied.length) { <p>{{ 'voicePipelines.from.left' | transloco: {names: from.not_copied.join(', ')} }}</p> }
          </div>
        }
      </div>
    }

    @for (stage of stages; track stage) {
      <app-voice-stage [stage]="stage" [choices]="choices()" [engine]="engine()" [readOnly]="readOnly()" [errors]="errors()"
        [reset]="lost()[stage] ?? null" [room]="stage === 'llm' ? room() : ''" [projects]="projects()"
        (modelChanged)="choose(stage, $event)" (undone)="undo(stage)" (changed)="changed.emit($event)" />
    }

    <section>
      <h3>{{ 'voicePipelines.shared.title' | transloco }}</h3>
      <app-voice-settings [settings]="talk().top" [choices]="choices()" [engine]="engine()" [readOnly]="readOnly()" [errors]="errors()"
        (changed)="changed.emit($event)" />
      @for (part of talk().parts; track part.name) {
        <app-expander size="sm" [heading]="'voicePipelines.shared.' + part.name | transloco"
          [question]="part.name === 'sentences' ? ('voicePipelines.shared.sentencesInfo' | transloco) : ''" [(expanded)]="open[part.name]">
          <app-voice-settings [settings]="part.top" [choices]="choices()" [engine]="engine()" [readOnly]="readOnly()" [errors]="errors()"
            (changed)="changed.emit($event)" />
          <h4>{{ 'voicePipelines.stage.advanced' | transloco }}</h4>
          <app-voice-settings [settings]="part.advanced" [choices]="choices()" [engine]="engine()" [readOnly]="readOnly()" [errors]="errors()"
            (changed)="changed.emit($event)" />
        </app-expander>
      }
    </section>
  `,
  styles: [`
    :host { display: flex; flex-direction: column; gap: 1rem; min-width: 0; }
    app-voice-stage, section { padding-top: 1rem; border-top: 1px solid var(--border-hairline); }
    section { display: flex; flex-direction: column; gap: 0.75rem; }
    h3 { margin: 0; font-size: 1rem; }
    h4 { margin: 1rem 0 0.75rem; font-size: 0.875rem; }
    p { margin: 0; font-size: 0.875rem; overflow-wrap: anywhere; }
    .notice, .warn { padding: 0.5rem 0.75rem; border-radius: var(--radius-control); color: var(--text-primary); }
    .notice { background: var(--info-tint); }
    .warn { background: var(--warning-tint); }
  `],
})
export class VoiceStagesComponent {
  readonly choices = input.required<VoiceChoices>();
  readonly engine = input.required<VoiceDraft>();
  readonly readOnly = input(false);
  readonly errors = input<VoiceErrors>({});
  /** That the texts leave no room for a talk. */
  readonly room = input('');
  /** Whose grants count for what a person may use. */
  readonly projects = input<readonly string[]>([]);
  readonly changed = output<VoiceDraft>();

  protected readonly stages = VOICE_STAGES;
  protected readonly id = `srw-voice-stages-${nextId++}`;
  protected readonly able = computed(() => ownVoices(this.choices()));
  protected readonly installed = computed(() => this.choices().gateways.flatMap(({models}) => models));
  protected readonly copyable = computed(() => this.installed().some(({engine}) => engine));
  protected readonly talk = computed(() => {
    const settings = talkSettings(this.choices());
    const part = (name: 'turns' | 'sentences', all: VoiceSetting[]) =>
      ({name, all, top: all.filter(({advanced}) => !advanced), advanced: all.filter(({advanced}) => advanced)});
    const top = settings.filter(({node}) => node.kind === 'enum');
    return {top, parts: [
      part('turns', settings.filter(({path}) => path.includes('.'))),
      part('sentences', settings.filter((setting) => !setting.path.includes('.') && !top.includes(setting))),
    ]};
  });
  protected readonly open = {turns: this.opensFor(0), sentences: this.opensFor(1)};

  protected readonly lost = signal<Partial<Record<VoiceStage, Lost>>>({});
  protected readonly copied = signal<(InstalledVoice & {before: VoiceDraft}) | null>(null);
  /** Undo takes back the copy, never what somebody did with it since. */
  protected readonly untouched = computed(() => JSON.stringify(this.copied()?.engine) === JSON.stringify(this.engine()));

  protected choose(stage: VoiceStage, model: string): void {
    const engine = this.engine();
    const next = withModel(this.choices(), engine, stage, model);
    const before = engine[stage];
    const count = settingsSet(before) - settingsSet(next[stage]);
    // Through a model without settings of its own, the ones from before can still come back.
    if (before && count > 0) {
      const label = modelOf(this.choices(), stage, engine)?.label ?? before.model;
      this.lost.update((lost) => ({...lost, [stage]: {model: label, count, before}}));
    }
    this.changed.emit(next);
  }

  protected undo(stage: VoiceStage): void {
    const lost = this.lost()[stage];
    this.lost.update(({[stage]: _undone, ...others}) => others);
    if (lost) this.changed.emit({...this.engine(), [stage]: lost.before});
  }

  protected copy(id: string | null): void {
    const voice = this.installed().find((each) => each.id === id);
    if (!voice?.engine) return;
    this.lost.set({});
    this.copied.set({...voice, before: this.engine()});
    this.changed.emit(copyInstalled(voice.engine));
  }

  protected undoCopy(): void {
    const {before} = this.copied()!;
    this.copied.set(null);
    this.lost.set({});
    this.changed.emit(before);
  }

  /** Whether a closed part is open: a refused setting in it must be seen. */
  private opensFor(part: number) {
    return linkedSignal<boolean, boolean>({
      source: () => refusedAmong(this.talk().parts[part].all, this.engine(), this.errors()),
      computation: (refused, before) => refused || (before?.value ?? false),
    });
  }
}
