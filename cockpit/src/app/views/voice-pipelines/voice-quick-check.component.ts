import {ChangeDetectionStrategy, Component, DestroyRef, computed, effect, inject, input, output, signal} from '@angular/core';
import {TranslocoPipe, TranslocoService} from '@jsverse/transloco';
import {VoiceLive, isGptLive} from '../../core/models/voice.model';
import {VoiceTestStep, VoiceTestStepName} from '../../core/models/voice-test.model';
import {VoiceTestRun, VoiceTestService} from '../../core/services/voice-test.service';
import {AppIconComponent} from '../../ui/icon';
import {AppSpinnerComponent} from '../../ui/spinner';
import {VoiceTestControlComponent} from './voice-test-control.component';
import {failureText, modelOfStage, seconds, textOf} from './voice-test-texts';

const ROOT = 'voicePipelines.check';
/** The steps in their order, and whose server each one asks. */
const STEPS = [['speak', 'tts'], ['hear', 'stt'], ['answer', 'llm'], ['hand_over', 'llm']] as const;
/** `warned`: it works, and there is something to know about it. */
type StepState = 'waiting' | 'running' | 'good' | 'warned' | 'bad' | 'skipped';
const ICONS: Partial<Record<StepState, string>> = {
  waiting: 'radio_button_unchecked', good: 'check_circle', warned: 'warning', bad: 'error', skipped: 'do_not_disturb_on',
};

/**
 * One tap, and each server of a voice is asked once: does it answer, and how
 * fast (browser_live_talk.md §4.11 step 3). The voice as it stands in the form,
 * or in `brief` one that is only named: one button, and then what is wrong.
 */
@Component({
  selector: 'app-voice-quick-check',
  standalone: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [TranslocoPipe, AppIconComponent, AppSpinnerComponent, VoiceTestControlComponent],
  template: `
    @if (!brief()) { <h2>{{ 'voicePipelines.check.title' | transloco }}</h2> }
    @if (gptLive()) {
      <p class="hint">{{ 'voicePipelines.check.gptLive' | transloco }}@if (!brief()) { {{ 'voicePipelines.check.gptLiveTalk' | transloco }}}</p>
    } @else {
      @if (!brief()) { <p class="hint">{{ 'voicePipelines.check.hint' | transloco }}</p> }
      <app-voice-test-control [run]="run()" [start]="(brief() ? 'voicePipelines.check.title' : 'voicePipelines.check.start') | transloco"
        [again]="'voicePipelines.check.again' | transloco" [progress]="progress()"
        [disabled]="disabled()" [changed]="changed()" [result]="result()" (began)="begin()" />
      @if (shown(); as steps) {
        <ol>
          @for (step of steps; track step.name) {
            <li [attr.data-state]="step.state">
              <span class="state" role="img" [attr.aria-label]="'voicePipelines.check.state.' + (step.state === 'warned' ? 'good' : step.state) | transloco">
                @if (step.state === 'running') { <app-spinner size="sm" /> } @else { <app-icon>{{ icons[step.state] }}</app-icon> }
              </span>
              <div class="what">
                <span class="name">{{ 'voicePipelines.check.step.' + step.name | transloco }}</span>
                <span class="model">{{ step.model }}</span>
              </div>
              @if (step.seconds !== null) { <span class="time">{{ 'voicePipelines.test.seconds' | transloco: {time: time(step.seconds)} }}</span> }
              @if (step.line; as line) {
                @for (text of says(line); track $index) { <p>{{ text }}</p> }
              }
            </li>
          }
        </ol>
      }
    }
  `,
  styles: [`
    :host { display: flex; flex-direction: column; gap: 0.75rem; min-width: 0; }
    h2 { margin: 0; font-size: 1rem; }
    p { margin: 0; color: var(--text-secondary); font-size: 0.875rem; overflow-wrap: anywhere; }
    ol { list-style: none; margin: 0; padding: 0; display: flex; flex-direction: column; }
    li { display: grid; grid-template-columns: 1.5rem minmax(0, 1fr) auto; gap: 0.25rem 0.5rem; align-items: start; padding: 0.625rem 0; border-top: 1px solid var(--border-hairline); font-size: 0.875rem; }
    .state { display: grid; place-items: center; height: 1.25rem; color: var(--text-muted); }
    [data-state='good'] .state { color: var(--success); }
    [data-state='warned'] .state { color: var(--warning); }
    [data-state='bad'] .state { color: var(--danger); }
    .what { display: flex; flex-wrap: wrap; gap: 0 0.5rem; min-width: 0; }
    .name { font-weight: 600; color: var(--text-primary); }
    .model { min-width: 0; overflow-wrap: anywhere; color: var(--text-secondary); }
    .time { white-space: nowrap; font-variant-numeric: tabular-nums; color: var(--text-secondary); }
    li p { grid-column: 2 / -1; }
    [data-state='bad'] p { color: var(--text-primary); }
  `],
})
export class VoiceQuickCheckComponent {
  private readonly tests = inject(VoiceTestService);
  private readonly transloco = inject(TranslocoService);

  /** The block of the voice as the form has it now. */
  readonly live = input.required<VoiceLive>();
  /** The form knows itself that this voice cannot speak yet. */
  readonly disabled = input(false);
  /** Outside of a voice's form: no heading, only the steps that are not good, and no word about what stands around it there. */
  readonly brief = input(false);
  /** What of the draft the server refused: its path (`live.engine.tts.voice`) and the reason. */
  readonly refused = output<{field: string; message: string}>();

  protected readonly icons = ICONS;
  protected readonly run = signal<VoiceTestRun | null>(null);
  protected readonly gptLive = computed(() => isGptLive((this.live().engine as {model?: string}).model));
  /** What the voice is tried out with in writing is no part of this. */
  private readonly draft = computed((): VoiceLive => {
    const {engine, prompt} = this.live();
    return {engine, ...(prompt && {prompt})};
  });
  protected readonly changed = computed(() => !!this.run() && JSON.stringify(this.draft()) !== JSON.stringify(this.run()!.live));

  /** Every step from the beginning on, so that a person sees what is still to come. */
  protected readonly steps = computed(() => {
    const run = this.run();
    if (!run || run.phase() === 'refused') return null;
    const lines = run.steps();
    const next = run.active() ? STEPS.findIndex(([name]) => !lines.some(({step}) => step === name)) : -1;
    return STEPS.map(([name, stage], at) => {
      const line = lines.find(({step}) => step === name) ?? null;
      const state: StepState = line ? stateOf(line) : at === next ? 'running' : 'waiting';
      return {name, state, line, model: modelOfStage(run.live, stage), seconds: line?.seconds ?? null};
    });
  });
  protected readonly allGood = computed(() => !!this.steps()?.every(({state}) => state === 'good' || state === 'warned'));
  protected readonly shown = computed(() => {
    const steps = this.steps();
    if (!this.brief()) return steps;
    const wrong = steps?.filter(({state}) => state === 'bad' || state === 'warned' || state === 'skipped');
    return wrong?.length ? wrong : null;
  });

  constructor() {
    effect(() => {
      const refusal = this.run()?.refusal();
      if (refusal?.field) this.refused.emit({field: refusal.field, message: refusal.message ?? ''});
    });
    inject(DestroyRef).onDestroy(() => this.run()?.stop());
  }

  begin(): void {
    const run = this.tests.start(this.draft(), {mode: 'quick'});
    if (run) this.run.set(run);
  }

  /** Where it is, while its steps are not shown. */
  protected progress(): string {
    const at = this.brief() ? this.steps()?.findIndex(({state}) => state === 'running') ?? -1 : -1;
    return at < 0 ? '' : `${this.transloco.translate(`${ROOT}.step.${STEPS[at][0]}`)} · ${at + 1}/${STEPS.length}`;
  }

  protected result(): string {
    if (!this.allGood()) return '';
    const good = this.transloco.translate(`${ROOT}.allGood`);
    const first = this.brief() ? this.steps()![0].line?.first_s : null;
    return typeof first === 'number' ? `${good} ${this.transloco.translate(`${ROOT}.said.speak`, {time: this.time(first)})}` : good;
  }

  protected time(value: number): string {
    return seconds(this.transloco, value);
  }

  /** What came of a step, in sentences. Read in the template, so that it follows the language. */
  protected says(line: VoiceTestStep): string[] {
    const text = (key: string, values?: object) => this.transloco.translate(`${ROOT}.${key}`, values as Record<string, unknown>);
    if (line.right === null) {
      return [(line.kind && textOf(this.transloco, `${ROOT}.skipped.${line.kind}`)) || failureText(this.transloco, line.kind, line.stage, this.run()!.live)];
    }
    if (line.right) {
      const said: Record<VoiceTestStepName, object> = {
        speak: {time: this.time(line.first_s ?? 0)}, hear: {text: line.heard}, answer: {text: line.said}, hand_over: {text: line.request},
      };
      return [text(`said.${line.step}`, said[line.step]), ...(line.repaired ? [text('repaired')] : [])];
    }
    if (line.step === 'hear') return [line.heard ? text('bad.hear', {text: line.heard}) : text('bad.hearNothing')];
    if (line.step === 'hand_over') {
      return [line.said ? text('bad.hand_over', {text: line.said}) : text('bad.handOverNothing'), ...(this.brief() ? [] : [text('bad.situations')])];
    }
    return [text(`bad.${line.step}`)];
  }
}

function stateOf({right, repaired, seconds: took}: VoiceTestStep): StepState {
  if (right === null) return took === null ? 'skipped' : 'bad';
  if (!right) return 'bad';
  return repaired ? 'warned' : 'good';
}
