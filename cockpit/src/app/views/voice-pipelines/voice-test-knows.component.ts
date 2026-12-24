import {ChangeDetectionStrategy, Component, computed, inject, input, output} from '@angular/core';
import {TranslocoPipe, TranslocoService} from '@jsverse/transloco';
import {VoiceTest, VoiceTestExample, VoiceTestKnows} from '../../core/models/voice-test.model';
import {AutomationsService} from '../../core/services/automations.service';
import {AppFormFieldComponent} from '../../ui/form-field';
import {AppSelectComponent} from '../../ui/select';
import {AppTextareaComponent} from '../../ui/textarea';
import {VoiceErrors} from './voice-stages';
import {VoiceTestPlan, knowing, planOf, shownExample, withTexts} from './voice-tests';

const TEXTS = ['persona', 'facts', 'greeting'] as const;
let nextId = 0;

/**
 * What the assistant knows while a voice is tried out: an example, the texts of
 * one of the person's own live automations, or texts of their own. A voice holds
 * only one half of what an assistant is told; without the other, nobody could
 * say whether it should have asked the agent.
 */
@Component({
  selector: 'app-voice-test-knows',
  standalone: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [TranslocoPipe, AppFormFieldComponent, AppSelectComponent, AppTextareaComponent],
  template: `
    <app-form-field [forId]="id" [label]="'voicePipelines.tryText.knows.label' | transloco" [error]="errors()['knows'] ?? ''"
      [hint]="(plan().knows === 'automation' ? 'voicePipelines.tryText.knows.automationHint' : 'voicePipelines.tryText.knows.hint') | transloco">
      <app-select [inputId]="id" [value]="chosen()" [invalid]="!!errors()['knows']" [disabled]="readOnly()" (changed)="$event && choose($event)">
        @for (example of examples(); track example.name) {
          <option [value]="'example:' + example.name">
            {{ 'voicePipelines.tryText.knows.example' | transloco: {title: example.title, language: languageName(example.language)} }}
          </option>
        }
        @for (automation of automations(); track automation.id) {
          <option [value]="'automation:' + automation.id">{{ 'voicePipelines.tryText.knows.automation' | transloco: {name: automation.name} }}</option>
        }
        <option value="own">{{ 'voicePipelines.tryText.knows.own' | transloco }}</option>
        @if (unlisted(); as name) { <option [value]="chosen()">{{ 'voicePipelines.tryText.knows.missing' | transloco: {name} }}</option> }
      </app-select>
    </app-form-field>

    @if (plan().example?.test?.knows; as knows) {
      <details>
        <summary>{{ 'voicePipelines.tryText.knows.show' | transloco }}</summary>
        <dl>
          @for (key of texts; track key) {
            @if (knows[key]; as text) { <dt>{{ 'voicePipelines.tryText.knows.' + key | transloco }}</dt> <dd>{{ text.trim() }}</dd> }
          }
        </dl>
      </details>
    }
    @if (plan().knows === 'own') {
      @for (key of texts; track key) {
        <app-form-field [forId]="id + '-' + key" [label]="'voicePipelines.tryText.knows.' + key | transloco" [optional]="'voicePipelines.form.optional' | transloco"
          [error]="errors()[key] ?? ''">
          <app-textarea [inputId]="id + '-' + key" [rows]="key === 'facts' ? 5 : 2" [value]="test()?.knows?.[key] ?? ''" [disabled]="readOnly()"
            [invalid]="!!errors()[key]" (changed)="edited.emit(withTexts(key, $event))" />
        </app-form-field>
      }
    }
    @if (plan().knows !== 'example') {
      <app-form-field [forId]="id + '-answer'" [label]="'voicePipelines.tryText.knows.answer' | transloco" [optional]="'voicePipelines.form.optional' | transloco"
        [error]="errors()['answer'] ?? ''">
        <app-textarea [inputId]="id + '-answer'" [rows]="2" [value]="test()?.answer ?? ''" [disabled]="readOnly()" [invalid]="!!errors()['answer']"
          (changed)="edited.emit(withAnswer($event))" />
      </app-form-field>
    }
    @if (test()?.answers?.length; as count) { <p>{{ 'voicePipelines.tryText.knows.prepared' | transloco: {count} }}</p> }
  `,
  styles: [`
    :host { display: flex; flex-direction: column; gap: 0.75rem; min-width: 0; }
    p, dl, dd { margin: 0; overflow-wrap: anywhere; }
    p, details { font-size: 0.8rem; color: var(--text-secondary); }
    summary { width: fit-content; cursor: pointer; color: var(--accent-color); }
    summary:focus-visible { outline: 2px solid var(--accent-color); outline-offset: 2px; }
    dt { margin-top: 0.5rem; color: var(--text-muted); font-size: 0.75rem; }
    dd { white-space: pre-line; color: var(--text-primary); }
    @media (width <= 768px) { summary { min-height: 44px; align-content: center; } }
  `],
})
export class VoiceTestKnowsComponent {
  private readonly transloco = inject(TranslocoService);
  private readonly mine = inject(AutomationsService);

  readonly test = input<VoiceTest | undefined>();
  readonly plan = input.required<VoiceTestPlan>();
  readonly examples = input<readonly VoiceTestExample[]>([]);
  /** What the voice speaks. */
  readonly language = input('');
  readonly readOnly = input(false);
  readonly errors = input<VoiceErrors>({});
  readonly edited = output<VoiceTest | undefined>();

  protected readonly id = `srw-voice-knows-${nextId++}`;
  protected readonly texts = TEXTS;
  protected readonly automations = computed(() => this.mine.automations().filter((each) => each.trigger_type === 'live'));
  protected readonly chosen = computed(() => {
    const [{knows, example}, test] = [this.plan(), this.test()];
    if (knows === 'automation') return `automation:${test?.knows?.automation}`;
    return knows === 'own' ? 'own' : `example:${example?.name ?? test?.knows?.example ?? ''}`;
  });
  /** What is stored and not offered: an automation that is gone or somebody else's, an example of another version. */
  protected readonly unlisted = computed(() => {
    const {example, automation} = this.test()?.knows ?? {};
    if (automation) return this.automations().some(({id}) => id === automation) ? null : automation;
    return example && this.plan().knows === 'example' && !this.plan().example ? example : null;
  });

  constructor() {
    this.mine.loadMine();
  }

  protected choose(key: string): void {
    const [test, name] = [this.test(), key.slice(key.indexOf(':') + 1)];
    if (key === this.chosen()) return;
    if (key.startsWith('example:')) this.edited.emit(shownExample(test, name, planOf(undefined, this.examples(), this.language())));
    else this.edited.emit(knowing(key === 'own' ? 'own' : {automation: name}, test, this.plan()));
  }

  protected withTexts(key: (typeof TEXTS)[number], text: string): VoiceTest {
    return withTexts(this.test() ?? {}, {[key]: text} as Pick<VoiceTestKnows, typeof key>);
  }

  protected withAnswer(text: string): VoiceTest {
    const {answer: _, ...rest} = this.test() ?? {};
    return {...rest, ...(text.trim() && {answer: text.trim()})};
  }

  /** "German", in the person's language. Read in the template. */
  protected languageName(code: string): string {
    return new Intl.DisplayNames(this.transloco.getActiveLang(), {type: 'language'}).of(code) ?? code;
  }
}
