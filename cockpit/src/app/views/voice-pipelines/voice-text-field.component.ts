import {ChangeDetectionStrategy, Component, computed, inject, input, output, signal} from '@angular/core';
import {TranslocoPipe, TranslocoService} from '@jsverse/transloco';
import {MAX_VOICE_TEXT} from '../../core/models/voice.model';
import {AppFormFieldComponent} from '../../ui/form-field';
import {AppIconComponent} from '../../ui/icon';
import {AppTextareaComponent} from '../../ui/textarea';

let nextId = 0;

/**
 * One of the two texts a person gives a voice: how it speaks (at the voice)
 * and what it should know (at the live job). The info button says which text
 * belongs where, and the count is read while typing.
 */
@Component({
  selector: 'app-voice-text-field',
  standalone: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [TranslocoPipe, AppFormFieldComponent, AppIconComponent, AppTextareaComponent],
  template: `
    <app-form-field [forId]="id" [label]="label()" [optional]="'voicePipelines.form.optional' | transloco"
      [error]="error() || (over() > 0 ? count() : '')" [hint]="count()">
      <button formFieldAction type="button" class="about" [attr.aria-expanded]="open()" [attr.aria-controls]="id + '-info'"
        [attr.aria-label]="'voicePipelines.text.about' | transloco: {field: label()}" (click)="open.set(!open())">
        <app-icon size="sm">info</app-icon>
      </button>
      <p class="info" [id]="id + '-info'" [hidden]="!open()">{{ info() }}</p>
      <app-textarea [inputId]="id" [value]="value()" [rows]="rows()" [disabled]="disabled()"
        [placeholder]="disabled() ? '' : placeholder()" [invalid]="!!error() || over() > 0" (valueChange)="edited.emit($event)" />
    </app-form-field>
  `,
  styles: [`
    :host { display: block; }
    .about { display: inline-grid; place-items: center; min-width: 24px; min-height: 24px; padding: 0; border: 0; border-radius: var(--radius-control); background: none; color: var(--text-muted); cursor: pointer; }
    .about:hover, .about[aria-expanded='true'] { color: var(--text-primary); }
    .about:focus-visible { outline: 2px solid var(--accent-color); outline-offset: 2px; }
    .info { margin: 0 0 0.5rem; padding: 0.5rem 0.75rem; border-radius: var(--radius-control); background: var(--info-tint); color: var(--text-primary); font-size: 0.85rem; }
    @media (width <= 768px) { .about { min-width: 44px; min-height: 44px; } }
  `],
})
export class VoiceTextFieldComponent {
  private readonly transloco = inject(TranslocoService);

  readonly label = input.required<string>();
  readonly info = input.required<string>();
  readonly value = input('');
  readonly placeholder = input('');
  readonly rows = input(4);
  readonly disabled = input(false);
  /** The server's refusal of this text. */
  readonly error = input('');
  /** Every change while somebody types. */
  readonly edited = output<string>();

  protected readonly id = `srw-voice-text-${nextId++}`;
  protected readonly open = signal(false);
  protected readonly over = computed(() => this.value().trim().length - MAX_VOICE_TEXT);

  /** Read in the template, so that it follows the language. */
  protected count(): string {
    const numbers = new Intl.NumberFormat(this.transloco.getActiveLang());
    const over = this.over();
    return this.transloco.translate(over > 0 ? 'voicePipelines.text.tooLong' : 'voicePipelines.text.count', {
      count: numbers.format(this.value().trim().length), max: numbers.format(MAX_VOICE_TEXT), over: numbers.format(over),
    });
  }
}
