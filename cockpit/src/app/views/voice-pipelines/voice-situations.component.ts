import {ChangeDetectionStrategy, Component, DestroyRef, computed, effect, inject, input, output, signal} from '@angular/core';
import {toSignal} from '@angular/core/rxjs-interop';
import {TranslocoPipe, TranslocoService} from '@jsverse/transloco';
import {VoiceLive, isGptLive} from '../../core/models/voice.model';
import {VoiceSituation, VoiceTest, VoiceTestExamples} from '../../core/models/voice-test.model';
import {VoiceTestRun, VoiceTestService} from '../../core/services/voice-test.service';
import {AppButtonComponent} from '../../ui/button';
import {AppFormFieldComponent} from '../../ui/form-field';
import {AppSelectComponent} from '../../ui/select';
import {AppSpinnerComponent} from '../../ui/spinner';
import {VoiceSituationComponent} from './voice-situation.component';
import {VoiceErrors} from './voice-stages';
import {VoiceTestControlComponent} from './voice-test-control.component';
import {VoiceTestKnowsComponent} from './voice-test-knows.component';
import {refusalText} from './voice-test-texts';
import {answersOf, planOf, refusedAt, sameVoice, scoreOf, shownExample, withKnows, withSituations, withTest} from './voice-tests';
import {voiceLanguage} from './voice-texts';

/** Until the server has said it. */
const DEFAULTS: VoiceTestExamples = {examples: [], runs: 5, max_runs: 15};
const NEW: VoiceSituation = {say: '', handover: 'must'};
const NONE: VoiceErrors = {};

/**
 * What people might say to a voice, asked in writing and judged by rules: must
 * it ask the agent, or answer itself (browser_live_talk.md §4.11 step 3). Each
 * one several times, because a voice that is right four times out of five passes
 * a single run just as well. The voice as it stands in the form.
 */
@Component({
  selector: 'app-voice-situations',
  standalone: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [
    TranslocoPipe, AppButtonComponent, AppFormFieldComponent, AppSelectComponent, AppSpinnerComponent, VoiceSituationComponent,
    VoiceTestControlComponent, VoiceTestKnowsComponent,
  ],
  template: `
    <h2>{{ 'voicePipelines.tryText.title' | transloco }}</h2>
    <p>{{ (gptLive() ? 'voicePipelines.tryText.gptLive' : 'voicePipelines.tryText.hint') | transloco }}</p>
    @if (failed()) {
      <p class="note" role="alert">
        {{ 'voicePipelines.tryText.examplesFailed' | transloco }}
        <app-button class="retry" size="sm" variant="secondary" (clicked)="load()">{{ 'voicePipelines.tryText.retry' | transloco }}</app-button>
      </p>
    }
    @if (!read() && !failed()) {
      <app-spinner size="sm" />
    } @else {
      <app-voice-test-knows [test]="test()" [plan]="plan()" [examples]="shipped().examples" [language]="speaks()" [readOnly]="readOnly()"
        [errors]="errorsAt()" (edited)="change($event)" />
      @if (replaced()) {
        <p class="note replaced" role="status">
          {{ 'voicePipelines.tryText.replaced' | transloco }}
          <app-button class="undo" size="sm" variant="secondary" (clicked)="undo()">{{ 'voicePipelines.undo' | transloco }}</app-button>
        </p>
      }

      @if (!gptLive()) {
        <app-form-field class="runs" orientation="horizontal" forId="srw-voice-test-runs" [label]="'voicePipelines.tryText.runs' | transloco">
          <app-select inputId="srw-voice-test-runs" [value]="'' + runs()" (changed)="often.set(+$event!)">
            @for (count of counts(); track count) { <option [value]="count">{{ count }}×</option> }
          </app-select>
        </app-form-field>
        <app-voice-test-control [run]="run()" [start]="'voicePipelines.tryText.start' | transloco" [again]="'voicePipelines.tryText.again' | transloco"
          [disabled]="disabled() || !plan().situations.length" [changed]="changed()" [progress]="progress()" [result]="result()" (began)="begin()">
          @if (plan().situations.length) { <span class="plan">{{ (plan().situations.length === 1 ? 'voicePipelines.tryText.planOne' : 'voicePipelines.tryText.plan') | transloco: size() }}</span> }
        </app-voice-test-control>

        <details [open]="unfolded()" (toggle)="listed.set($any($event.target).open)">
          <summary>{{ 'voicePipelines.tryText.list' | transloco: {count: plan().situations.length} }}</summary>
          <div class="list">
            @if (!readOnly() && plan().example && plan().situations.length) {
              @if (plan().own) {
                <app-button class="back" size="sm" variant="ghost" (clicked)="back()">{{ 'voicePipelines.tryText.back' | transloco }}</app-button>
              } @else { <p class="small">{{ 'voicePipelines.tryText.fromExample' | transloco }}</p> }
            }
            @if (errorsAt()['situations']; as error) { <p class="error" role="alert">{{ error }}</p> }
            @if (rows().length) {
              <ul>
                @for (row of rows(); track $index) {
                  <li>
                    <app-voice-situation [situation]="row" [answers]="answers()[$index]" [tested]="run()?.live ?? null" [enough]="shipped().runs"
                      [tried]="tried()" [readOnly]="readOnly()" [errors]="errorsAt($index)" [open]="open() === $index" (openChange)="show($index, $event)"
                      (edited)="edit($index, $event)" (removed)="remove($index)" />
                  </li>
                }
              </ul>
            } @else { <p class="none">{{ 'voicePipelines.tryText.none' | transloco }}</p> }
            @if (!readOnly()) {
              <app-button class="add" size="sm" variant="secondary" [disabled]="!!adding()" (clicked)="add()">{{ 'voicePipelines.tryText.add' | transloco }}</app-button>
            }
          </div>
        </details>
      }
    }
  `,
  styles: [`
    :host { display: flex; flex-direction: column; gap: 0.75rem; min-width: 0; }
    h2 { margin: 0; font-size: 1rem; }
    .list { display: flex; flex-direction: column; gap: 0.75rem; margin-top: 0.5rem; }
    summary { width: fit-content; cursor: pointer; color: var(--accent-color); font-size: 0.875rem; font-weight: 600; }
    summary:focus-visible { outline: 2px solid var(--accent-color); outline-offset: 2px; }
    p { margin: 0; color: var(--text-secondary); font-size: 0.875rem; overflow-wrap: anywhere; }
    .small { font-size: 0.8rem; }
    .plan { font-size: 0.8rem; }
    .note { display: flex; flex-wrap: wrap; align-items: center; gap: 0.5rem; padding: 0.5rem 0.75rem; border-radius: var(--radius-control); background: var(--info-tint); color: var(--text-primary); }
    .error { color: var(--danger); }
    .runs { max-width: 14rem; }
    .back, .add { align-self: flex-start; }
    ul { list-style: none; margin: 0; padding: 0; }
    li { padding: 0.75rem 0; border-top: 1px solid var(--border-hairline); }
    li:last-child { border-bottom: 1px solid var(--border-hairline); }
    @media (width <= 768px) { summary { min-height: 44px; align-content: center; } }
  `],
})
export class VoiceSituationsComponent {
  private readonly tests = inject(VoiceTestService);
  private readonly transloco = inject(TranslocoService);

  /** The block of the voice as the form has it now. */
  readonly live = input.required<VoiceLive>();
  /** What the voice speaks, when the form knows it: its example is in that language. */
  readonly language = input<string | null>(null);
  /** The form knows itself that this voice cannot speak yet. */
  readonly disabled = input(false);
  readonly readOnly = input(false);
  /** What of the draft the server refused: its path (`live.engine.llm.model`) and the reason. */
  readonly refused = output<{field: string; message: string}>();
  /** The `test` block to keep with the voice; undefined when nothing of its own is left. */
  readonly edited = output<VoiceTest | undefined>();

  protected readonly read = signal<VoiceTestExamples | null>(null);
  protected readonly failed = signal(false);
  protected readonly shipped = computed(() => this.read() ?? DEFAULTS);
  protected readonly run = signal<VoiceTestRun | null>(null);
  protected readonly often = signal<number | null>(null);
  protected readonly counts = computed(() => {
    const {runs, max_runs: most} = this.shipped();
    return [...new Set([1, 3, runs, 10, most])].filter((count) => count <= most).sort((a, b) => a - b);
  });
  protected readonly runs = computed(() => this.often() ?? this.shipped().runs);
  /** The list is long: it is folded until there is something to see in it, or nothing yet. */
  protected readonly listed = signal(false);
  protected readonly unfolded = computed(() => this.listed() || !this.rows().length);
  /** The situation whose fields are shown. */
  protected readonly open = signal<number | null>(null);
  /** A new one, until it has its sentence. */
  protected readonly adding = signal<VoiceSituation | null>(null);
  /** What a choice took away, until something else is changed. */
  protected readonly replaced = signal<VoiceTest | null>(null);

  protected readonly gptLive = computed(() => isGptLive((this.live().engine as {model?: string}).model));
  protected readonly test = computed(() => this.live().test as VoiceTest | undefined);
  protected readonly speaks = computed(() => this.language() ?? voiceLanguage(this.transloco));
  protected readonly plan = computed(() => planOf(this.test(), this.shipped().examples, this.speaks()));
  protected readonly rows = computed(() => [...this.plan().situations, ...(this.adding() ? [this.adding()!] : [])]);

  /** The draft with what the assistant knows here, for the talk beside it. */
  readonly known = computed(() => withKnows(this.live(), this.plan()));
  private readonly draft = computed(() => withTest(this.live(), this.plan()));
  /** What was asked in the last test. */
  private readonly tested = computed(() => ((this.run()?.live.test as VoiceTest | undefined)?.situations ?? []));
  protected readonly answers = computed(() => answersOf(this.rows(), this.tested(), this.run()?.answers() ?? []));
  protected readonly tried = computed(() => !!this.run()?.finished());
  /** Of a refused test any change counts, of the others what they were not made with. A
   *  situation that was changed only loses its own answers. */
  protected readonly changed = computed(() => {
    const run = this.run();
    if (!run) return false;
    return run.refusal() ? JSON.stringify(run.live) !== JSON.stringify(this.draft()) : !sameVoice(run.live, this.draft());
  });

  private readonly activeLanguage = toSignal(this.transloco.langChanges$);
  private readonly refusal = computed(() => {
    this.activeLanguage();
    const refusal = this.changed() ? null : this.run()?.refusal();
    const at = refusal && refusedAt(refusal.field);
    return at ? {situation: at.situation, errors: {[at.part]: refusalText(this.transloco, refusal)} as VoiceErrors} : null;
  });

  constructor() {
    this.load();
    effect(() => {
      const refusal = this.run()?.refusal();
      if (!refusal?.field) return;
      this.refused.emit({field: refusal.field, message: refusal.message ?? ''});
      const situation = refusedAt(refusal.field)?.situation;
      if (situation === undefined) return;
      this.listed.set(true);
      this.open.set(situation);
    });
    inject(DestroyRef).onDestroy(() => this.run()?.stop());
  }

  load(): void {
    this.failed.set(false);
    this.tests.examples().subscribe({next: (read) => this.read.set(read), error: () => this.failed.set(true)});
  }

  begin(): void {
    const run = this.tests.start(this.draft(), {mode: 'situations', runs: this.runs()});
    if (!run) return;
    this.run.set(run);
    this.listed.set(true);
  }

  /** What the server refused, by its field: of one situation, or of the rest. */
  protected errorsAt(situation?: number): VoiceErrors {
    const refusal = this.refusal();
    return refusal && refusal.situation === situation ? refusal.errors : NONE;
  }

  // -- the situations -----------------------------------------------------------

  protected show(at: number, open: boolean): void {
    this.open.set(open ? at : null);
    if (!open && at >= this.plan().situations.length) this.adding.set(null);  // it never got its sentence
  }

  protected add(): void {
    this.adding.set(NEW);
    this.listed.set(true);
    this.open.set(this.plan().situations.length);
  }

  protected edit(at: number, situation: VoiceSituation): void {
    const situations = [...this.plan().situations];
    if (at >= situations.length && !situation.say) {
      this.adding.set(situation);
      return;
    }
    situations[at] = situation;
    if (at === this.plan().situations.length) this.adding.set(null);
    this.keep(situations);
  }

  protected remove(at: number): void {
    this.open.set(null);
    if (at >= this.plan().situations.length) this.adding.set(null);
    else this.keep(this.plan().situations.filter((_, index) => index !== at));
  }

  protected back(): void {
    const {example} = this.plan();
    if (example) this.change(shownExample(this.test(), example.name, planOf(undefined, this.shipped().examples, this.speaks())));
  }

  private keep(situations: readonly VoiceSituation[]): void {
    this.replaced.set(null);
    this.edited.emit(withSituations(this.test(), this.plan(), situations));
  }

  /** What the assistant knows was changed. A choice that takes away what a person wrote can be undone. */
  protected change(test: VoiceTest | undefined): void {
    const [before, after] = [this.test(), planOf(test, this.shipped().examples, this.speaks())];
    const {knows, own} = this.plan();
    this.replaced.set(before && ((knows === 'own' && after.knows !== 'own') || (own && !after.own)) ? before : null);
    this.adding.set(null);
    this.open.set(null);
    this.edited.emit(test);
  }

  protected undo(): void {
    const before = this.replaced();
    this.replaced.set(null);
    if (before) this.edited.emit(before);
  }

  // -- read in the template, so that they follow the language ---------------------

  protected size(): {situations: number; runs: number; total: number} {
    const [situations, runs] = [this.plan().situations.length, this.runs()];
    return {situations, runs, total: situations * runs};
  }

  protected progress(): string {
    const [run, started] = [this.run(), this.run()?.started()];
    if (!run || !started) return '';
    const total = (started.situations ?? 0) * (started.runs ?? 0);
    return this.transloco.translate('voicePipelines.tryText.progress', {done: run.answers().length, total});
  }

  protected result(): string {
    const run = this.run();
    if (!run?.finished()) return '';
    const score = scoreOf(run.answers(), 1);
    return score.judged ? this.transloco.translate('voicePipelines.tryText.result', {...score}) : '';
  }
}
