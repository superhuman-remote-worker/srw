import {ChangeDetectionStrategy, Component, computed, inject, input, linkedSignal, output} from '@angular/core';
import {TranslocoService} from '@jsverse/transloco';
import {AppButtonComponent} from '../../ui/button';
import {AppFormFieldComponent} from '../../ui/form-field';
import {AppInputComponent} from '../../ui/input';
import {AppSelectComponent} from '../../ui/select';
import {AppTextareaComponent} from '../../ui/textarea';
import {VoiceSetting, linesOf, problemOf} from './voice-stages';
import {problemText} from './voice-texts';

let nextId = 0;

/**
 * One setting of a voice, drawn from its schema. Where nothing is set it says
 * so, with what counts then in brackets, and never shows that as if somebody
 * had chosen it.
 */
@Component({
  selector: 'app-voice-setting',
  standalone: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [AppButtonComponent, AppFormFieldComponent, AppInputComponent, AppSelectComponent, AppTextareaComponent],
  template: `
    <app-form-field [forId]="id" [label]="label()" [hint]="hint()" [error]="refusal()">
      @if (leaving(); as action) {
        <app-button formFieldAction variant="ghost" size="sm" (clicked)="changed.emit(action.value)">{{ leavingLabel(action.key) }}</app-button>
      }
      @switch (control()) {
        @case ('choice') {
          <app-select [inputId]="id" [value]="chosen()" [invalid]="!!refusal()" [disabled]="readOnly()" (changed)="choose($event)">
            <option value="">{{ unset() }}</option>
            @for (option of options(); track $index) { <option [value]="'' + $index">{{ option.label }}</option> }
          </app-select>
        }
        @case ('number') {
          <app-input [inputId]="id" type="number" [step]="node().integer ? 1 : 0.05" [value]="text()" [invalid]="!!refusal()"
            [disabled]="readOnly()" [placeholder]="unset()" (valueChange)="type($event)" />
        }
        @default {
          <!-- A text gets lines too: what counts when none is set must be readable on a phone. -->
          <app-textarea [inputId]="id" [value]="text()" [rows]="control() === 'lines' ? 4 : 2" [invalid]="!!refusal()" [disabled]="readOnly()"
            [placeholder]="unset()" (valueChange)="type($event)" />
        }
      }
    </app-form-field>
  `,
  styles: [':host { display: block; min-width: 0; }'],
})
export class VoiceSettingComponent {
  private readonly transloco = inject(TranslocoService);

  readonly setting = input.required<VoiceSetting>();
  readonly value = input<unknown>();
  /** What counts when nothing is set; undefined where that is not known. */
  readonly counts = input<unknown>();
  readonly readOnly = input(false);
  /** The server's refusal of this setting. */
  readonly error = input('');
  /** The new value while somebody types; undefined for "not set". */
  readonly changed = output<unknown>();

  protected readonly id = `srw-voice-setting-${nextId++}`;
  protected readonly node = computed(() => this.setting().node);
  private readonly choices = computed<unknown[]>(() => (this.node().kind === 'boolean' ? [true, false] : this.node().options));
  protected readonly control = computed(() => {
    const {kind} = this.node();
    if (kind === 'boolean' || kind === 'enum') return 'choice';
    return kind === 'list' ? 'lines' : kind === 'number' ? 'number' : 'text';
  });
  protected readonly chosen = computed(() => {
    const index = this.choices().indexOf(this.value());
    return index < 0 ? '' : String(index);
  });
  /** What stands in the field. It is kept as typed ("0." or an empty last line) while it means the same value. */
  protected readonly text = linkedSignal<unknown, string>({
    source: () => this.value(),
    computation: (value, before) => (before && same(this.meant(before.value), value) ? before.value : written(value)),
  });
  private readonly problem = computed(() => problemOf(this.node(), this.value()));
  private readonly isNothing = computed(() => this.value() === '' || isEmptyList(this.value()));
  /** Sentences that count when none are set can be left out: an empty field means "not set". */
  protected readonly leaving = computed(() => {
    const [control, counts] = [this.control(), this.counts()];
    if (this.readOnly() || (control !== 'lines' && control !== 'text')) return null;
    if (this.isNothing()) return {key: 'reset', value: undefined};
    if (this.value() !== undefined || !counts || isEmptyList(counts)) return null;
    return {key: 'leaveOut', value: control === 'lines' ? [] : ''};
  });

  // Read in the template, so that they follow the language.

  protected label(): string {
    return this.said('label') ?? this.node().label;
  }

  protected hint(): string {
    const {minimum: min, maximum: max} = this.node();
    const range = min === null && max === null ? '' : problemText(this.transloco, {
      reason: 'out_of_range', ...(min !== null && {min}), ...(max !== null && {max}),
    });
    // The schema's words are English: they only stand in for a setting this page has none for.
    const hint = this.said('hint') ?? (this.said('label') ? '' : this.node().description);
    return [hint, range].filter(Boolean).join(' ');
  }

  protected unset(): string {
    const text = (key: string, value?: string) => this.transloco.translate(`voicePipelines.setting.${key}`, {value});
    const value = this.value();
    // Set to nothing on purpose, which is something else than not set.
    if (this.isNothing()) return this.said('nothing') ?? text(value === '' ? 'nothing' : 'none');
    const counts = this.counts();
    if (counts === undefined) return text('notSet');
    const shown = Array.isArray(counts) ? counts.join(' / ') : typeof counts === 'number' ? this.number(counts) : this.optionLabel(counts);
    return shown ? text('notSetCounts', shown) : text('notSet');
  }

  protected leavingLabel(key: string): string {
    return (key === 'leaveOut' ? this.said('nothing') : null) ?? this.transloco.translate(`voicePipelines.setting.${key}`);
  }

  protected refusal(): string {
    const problem = this.problem();
    return this.error() || (problem ? problemText(this.transloco, problem) : '');
  }

  protected options(): {label: string}[] {
    return this.choices().map((option) => ({label: this.optionLabel(option)}));
  }

  protected choose(index: string | null): void {
    this.changed.emit(index ? this.choices()[Number(index)] : undefined);
  }

  protected type(text: string): void {
    this.text.set(text);
    this.changed.emit(this.meant(text));
  }

  private meant(text: string): unknown {
    switch (this.control()) {
      case 'lines': {
        const lines = linesOf(text);
        return lines.length ? lines : undefined;
      }
      case 'number': {
        const number = Number(text.trim());
        return text.trim() && Number.isFinite(number) ? number : undefined;
      }
      default:
        return text.trim() ? text : undefined;
    }
  }

  private optionLabel(option: unknown): string {
    if (typeof option === 'boolean') return this.transloco.translate(`voicePipelines.setting.${option ? 'on' : 'off'}`);
    return this.said(`options.${option}`) ?? String(option);
  }

  /** A text of this setting, or null for a setting newer than this page's words. */
  private said(key: string): string | null {
    const path = `voicePipelines.setting.${this.setting().texts}.${key}`;
    const text = this.transloco.translate(path);
    return text === path ? null : text;
  }

  private number(value: number): string {
    return new Intl.NumberFormat(this.transloco.getActiveLang(), {maximumFractionDigits: 6}).format(value);
  }
}

function written(value: unknown): string {
  if (Array.isArray(value)) return value.join('\n');
  return value === undefined || value === null ? '' : String(value);
}

function isEmptyList(value: unknown): boolean {
  return Array.isArray(value) && !value.length;
}

function same(a: unknown, b: unknown): boolean {
  return JSON.stringify(a) === JSON.stringify(b);
}
