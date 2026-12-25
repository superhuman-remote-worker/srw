import {ChangeDetectionStrategy, Component, computed, inject, input, model, output, signal} from '@angular/core';
import {TranslocoPipe, TranslocoService} from '@jsverse/transloco';
import {VoiceLive} from '../../core/models/voice.model';
import {HANDOVERS, VoiceSituation, VoiceTestAnswer} from '../../core/models/voice-test.model';
import {AppBadgeComponent} from '../../ui/badge';
import {AppButtonComponent} from '../../ui/button';
import {AppFormFieldComponent} from '../../ui/form-field';
import {AppIconComponent} from '../../ui/icon';
import {AppIconButtonComponent} from '../../ui/icon-button';
import {AppSelectComponent} from '../../ui/select';
import {AppTextareaComponent} from '../../ui/textarea';
import {VoiceErrors} from './voice-stages';
import {failureText, seconds, textOf} from './voice-test-texts';
import {fromLines, scoreOf, toLines} from './voice-tests';

const ROOT = 'voicePipelines.tryText';
const WORDS = ['must_say', 'must_not_say'] as const;
let nextId = 0;

/** One situation: what a person says, how often the voice did the right thing, and what it did each time. */
@Component({
  selector: 'app-voice-situation',
  standalone: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [
    TranslocoPipe, AppBadgeComponent, AppButtonComponent, AppFormFieldComponent, AppIconButtonComponent, AppIconComponent,
    AppSelectComponent, AppTextareaComponent,
  ],
  template: `
    <div class="head">
      <p class="say">{{ situation().say ? ('voicePipelines.test.quote' | transloco: {text: situation().say}) : ('voicePipelines.tryText.new' | transloco) }}</p>
      <app-icon-button size="sm" [ariaLabel]="toggle()" (clicked)="open.set(!open())">
        <app-icon size="sm">{{ open() ? 'check' : readOnly() ? 'visibility' : 'edit' }}</app-icon>
      </app-icon-button>
    </div>
    <div class="marks">
      <span class="rule">{{ 'voicePipelines.tryText.rule.' + situation().handover | transloco }}</span>
      @if (score().judged) {
        <app-badge class="score" size="sm" [tone]="score().tone">{{ 'voicePipelines.tryText.score' | transloco: score() }}</app-badge>
      }
      @if (score().repaired) { <app-badge class="forgot" size="sm" tone="warning">{{ 'voicePipelines.tryText.forgot' | transloco: score() }}</app-badge> }
      @if (score().failed) { <app-badge class="unanswered" size="sm" tone="danger">{{ 'voicePipelines.tryText.unanswered' | transloco: score() }}</app-badge> }
      @if (tried() && !answers().length && situation().say) { <span class="untried">{{ 'voicePipelines.tryText.untried' | transloco }}</span> }
    </div>

    @if (open()) {
      <div class="fields">
        <app-form-field [forId]="id + '-say'" [required]="true" [label]="'voicePipelines.tryText.field.say' | transloco" [error]="sayError()">
          <app-textarea [inputId]="id + '-say'" [rows]="3" [value]="situation().say" [disabled]="readOnly()" [invalid]="!!sayError()" (changed)="say($event)" />
        </app-form-field>
        <app-form-field [forId]="id + '-handover'" [label]="'voicePipelines.tryText.field.handover' | transloco" [error]="errors()['handover'] ?? ''">
          <app-select [inputId]="id + '-handover'" [value]="situation().handover" [disabled]="readOnly()" (changed)="$event && patch({handover: $event})">
            @for (rule of handovers; track rule) { <option [value]="rule">{{ 'voicePipelines.tryText.rule.' + rule | transloco }}</option> }
          </app-select>
        </app-form-field>
        @if (situation().handover !== 'must_not') {
          <app-form-field [forId]="id + '-answer'" [label]="'voicePipelines.tryText.field.answer' | transloco"
            [optional]="'voicePipelines.form.optional' | transloco" [error]="errors()['answer'] ?? ''" [hint]="'voicePipelines.tryText.field.answerHint' | transloco">
            <app-textarea [inputId]="id + '-answer'" [rows]="2" [value]="situation().answer ?? ''" [disabled]="readOnly()" [invalid]="!!errors()['answer']"
              (changed)="patch({answer: $event.trim() || undefined})" />
          </app-form-field>
        }
        @for (key of words; track key) {
          <app-form-field [forId]="id + '-' + key" [label]="'voicePipelines.tryText.field.' + key | transloco"
            [optional]="'voicePipelines.form.optional' | transloco" [error]="errors()[key] ?? ''"
            [hint]="$first ? ('voicePipelines.tryText.field.wordsHint' | transloco) : ''">
            <app-textarea [inputId]="id + '-' + key" [rows]="2" [value]="lines(key)" [disabled]="readOnly()" [invalid]="!!errors()[key]" (changed)="setWords(key, $event)" />
          </app-form-field>
        }
        <div class="actions">
          <app-button class="done" size="sm" variant="secondary" (clicked)="open.set(false)">{{ 'voicePipelines.tryText.done' | transloco }}</app-button>
          @if (!readOnly()) {
            <app-button class="remove" size="sm" variant="ghost" (clicked)="removed.emit()">{{ 'voicePipelines.tryText.remove' | transloco }}</app-button>
          }
        </div>
      </div>
    }

    @if (answers().length) {
      <details>
        <summary>{{ 'voicePipelines.tryText.answers' | transloco: {count: answers().length} }}</summary>
        <ol>
          @for (answer of answers(); track answer.run) {
            <li>
              <div class="marks">
                <app-badge size="xs" [tone]="answer.right ? 'success' : 'danger'">
                  {{ 'voicePipelines.tryText.' + (answer.right === null ? 'noAnswer' : answer.right ? 'right' : 'wrong') | transloco }}
                </app-badge>
                @if (answer.right !== null) {
                  <app-badge size="xs" [tone]="answer.got === 'handed_over' ? 'info' : 'neutral'">{{ 'voicePipelines.tryText.got.' + answer.got | transloco }}</app-badge>
                }
                @if (answer.repaired) { <app-badge size="xs" tone="warning">{{ 'voicePipelines.tryText.repaired' | transloco }}</app-badge> }
                @if (answer.asked_back) { <app-badge size="xs">{{ 'voicePipelines.tryText.askedBack' | transloco }}</app-badge> }
                <span class="time">{{ 'voicePipelines.test.seconds' | transloco: {time: time(answer.seconds)} }}</span>
              </div>
              @for (reason of reasons(answer); track $index) { <p class="why">{{ reason }}</p> }
              <dl>
                @if (answer.said) { <div><dt>{{ 'voicePipelines.tryText.said' | transloco }}</dt> <dd>{{ answer.said }}</dd></div> }
                @if (answer.request) { <div><dt>{{ 'voicePipelines.tryText.request' | transloco }}</dt> <dd>{{ answer.request }}</dd></div> }
                @if (answer.relayed) { <div><dt>{{ 'voicePipelines.tryText.relayed' | transloco }}</dt> <dd>{{ answer.relayed }}</dd></div> }
              </dl>
              @for (remark of remarks(answer); track $index) { <p class="remark">{{ remark }}</p> }
            </li>
          }
        </ol>
      </details>
    }
  `,
  styles: [`
    :host { display: flex; flex-direction: column; gap: 0.375rem; min-width: 0; font-size: 0.875rem; }
    p, dl, dd { margin: 0; overflow-wrap: anywhere; }
    .head { display: flex; align-items: flex-start; gap: 0.5rem; }
    .say { flex: 1; min-width: 0; color: var(--text-primary); }
    .marks { display: flex; flex-wrap: wrap; align-items: center; gap: 0.25rem 0.5rem; color: var(--text-secondary); font-size: 0.8rem; }
    .untried { color: var(--text-muted); }
    .fields { display: flex; flex-direction: column; gap: 0.75rem; padding: 0.75rem; border: 1px solid var(--border-hairline); border-radius: var(--radius-control); }
    .actions { display: flex; flex-wrap: wrap; gap: 0.5rem; }
    summary { width: fit-content; cursor: pointer; color: var(--accent-color); font-size: 0.8rem; }
    summary:focus-visible { outline: 2px solid var(--accent-color); outline-offset: 2px; }
    ol { list-style: none; margin: 0.375rem 0 0; padding: 0 0 0 0.75rem; border-left: 2px solid var(--border-hairline); display: flex; flex-direction: column; gap: 0.75rem; }
    li { display: flex; flex-direction: column; gap: 0.25rem; }
    dl { display: flex; flex-direction: column; gap: 0.25rem; }
    dt { color: var(--text-muted); font-size: 0.75rem; }
    dd { color: var(--text-primary); }
    .why { color: var(--danger); }
    .remark { color: var(--text-secondary); font-size: 0.8rem; }
    .time { font-variant-numeric: tabular-nums; }
    @media (width <= 768px) { summary { min-height: 44px; align-content: center; } }
  `],
})
export class VoiceSituationComponent {
  private readonly transloco = inject(TranslocoService);

  readonly situation = input.required<VoiceSituation>();
  /** What came of it so far, once per run. */
  readonly answers = input<readonly VoiceTestAnswer[]>([]);
  /** The voice that was tested, for the name of a model that failed. */
  readonly tested = input<VoiceLive | null>(null);
  /** From how many right answers on it is green. */
  readonly enough = input(5);
  /** A test was made: a situation without answers was changed or added since. */
  readonly tried = input(false);
  readonly readOnly = input(false);
  /** What was refused, by the name of its field. */
  readonly errors = input<VoiceErrors>({});
  /** Its fields are shown. */
  readonly open = model(false);
  readonly edited = output<VoiceSituation>();
  readonly removed = output<void>();

  protected readonly id = `srw-voice-situation-${nextId++}`;
  protected readonly handovers = HANDOVERS;
  protected readonly words = WORDS;
  protected readonly score = computed(() => scoreOf(this.answers(), this.enough()));
  private readonly blank = signal(false);

  /** A situation always has its sentence: an empty field changes nothing, and says so. */
  protected say(typed: string): void {
    const say = typed.trim();
    this.blank.set(!say);
    if (say) this.patch({say});
  }

  protected patch(change: Partial<VoiceSituation>): void {
    const next = Object.entries({...this.situation(), ...change}).filter(([, value]) => value !== undefined);
    this.edited.emit(Object.fromEntries(next) as unknown as VoiceSituation);
  }

  protected setWords(key: (typeof WORDS)[number], text: string): void {
    const words = fromLines(text);
    this.patch({[key]: words.length ? words : undefined});
  }

  protected lines(key: (typeof WORDS)[number]): string {
    return toLines(this.situation()[key]);
  }

  // Read in the template, so that they follow the language.
  protected sayError(): string {
    return this.blank() ? this.transloco.translate(`${ROOT}.field.sayNeeded`) : this.errors()['say'] ?? '';
  }

  protected toggle(): string {
    if (this.open()) return this.transloco.translate(`${ROOT}.done`);
    return this.transloco.translate(`${ROOT}.${this.readOnly() ? 'look' : 'change'}`, {say: this.situation().say});
  }

  protected time(value: number): string {
    return seconds(this.transloco, value);
  }

  /** Why an answer is wrong, or why there is none. */
  protected reasons(answer: VoiceTestAnswer): string[] {
    if (answer.right === null) {
      const tested = this.tested();
      return tested ? [failureText(this.transloco, answer.kind, 'llm', tested)] : [];
    }
    const either = this.transloco.translate(`${ROOT}.or`);
    return this.known((answer.why ?? []).map(({code, word}) => [`why.${code}`, {word: word?.split('|').join(either)}]));
  }

  /** What is good to know about an answer, right or wrong. */
  protected remarks(answer: VoiceTestAnswer): string[] {
    return this.known([...(answer.repaired ? [['repairedWhy'] as [string]] : []), ...(answer.remarks ?? []).map((code) => [`remark.${code}`] as [string])]);
  }

  private known(texts: [string, Record<string, unknown>?][]): string[] {
    return texts.map(([key, values]) => textOf(this.transloco, `${ROOT}.${key}`, values)).filter((text) => text !== null);
  }
}
