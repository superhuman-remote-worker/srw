import {ChangeDetectionStrategy, Component, computed, input, output} from '@angular/core';
import {AppChipComponent} from '../chip';
import {AppTooltipDirective} from '../tooltip';

/** One value a free-entry field offers as a preset. */
export interface PresetOption {
  /** What a click puts in the field. */
  value: string;
  /** The friendly text on the chip. */
  label: string;
  /** The exact value, when the label shortens it. Shown as the chip's tooltip and read out after the label. */
  hint?: string;
  /** A CSS colour drawn as a dot before the label, for a preset that is a
   *  colour. The label still names it. */
  swatch?: string;
}

/**
 * Preset values for a free-entry field: a row of chips that is always on
 * screen. One click fills the field, typing in the field still works, and the
 * chip whose value is in the field is shown pressed.
 *
 * Use it instead of an HTML datalist. Firefox draws no arrow for one, opens
 * it only on a double click, and lists the options' `label` attribute instead
 * of their value, so users there never learn that presets exist.
 *
 * The component only reports the pick. Put it next to the field and write the
 * picked value into the field's own state.
 */
@Component({
  selector: 'app-preset-chips',
  standalone: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [AppChipComponent, AppTooltipDirective],
  template: `
    @for (chip of chips(); track chip.value) {
      <!-- The native click, not the chip's (clicked) output: Enter and Space on
           the chip's button raise it too, and a disabled button raises none. -->
      <app-chip
        size="sm"
        [selected]="chip.value === value()"
        [disabled]="disabled()"
        [ariaLabel]="accessibleName(chip)"
        [appTooltip]="chip.hint ?? ''"
        tooltipPlacement="bottom"
        (click)="pick(chip)"
      >@if (chip.swatch) {<span class="swatch" aria-hidden="true" [style.background]="chip.swatch"></span>}{{ chip.label }}</app-chip>
    }
  `,
  styleUrl: './preset-chips.component.scss',
  host: {
    role: 'group',
    '[attr.aria-label]': 'ariaLabel() || null',
  },
})
export class AppPresetChipsComponent {
  options = input<readonly PresetOption[]>([]);
  /** The field's current value, in the same form as the options' `value`. */
  value = input<string>('');
  /**
   * Label of a first chip that empties the field, for a field whose empty
   * state means a default ("Family default"). No such chip when unset.
   */
  emptyLabel = input<string>('');
  /** What the empty state resolves to, as that chip's hint. */
  emptyHint = input<string>('');
  /** The empty chip's swatch (see `PresetOption.swatch`). */
  emptySwatch = input<string>('');
  disabled = input<boolean>(false);
  /** Names the group for assistive technology, for example "Context window presets". */
  ariaLabel = input<string>('');

  picked = output<string>();

  protected readonly chips = computed<readonly PresetOption[]>(() => {
    const label = this.emptyLabel();
    if (!label) return this.options();
    return [
      {value: '', label, hint: this.emptyHint() || undefined, swatch: this.emptySwatch() || undefined},
      ...this.options(),
    ];
  });

  /** The label first, so the spoken name starts with the text on screen. */
  protected accessibleName(chip: PresetOption): string {
    return chip.hint ? `${chip.label}, ${chip.hint}` : '';
  }

  protected pick(chip: PresetOption): void {
    if (this.disabled()) return;
    this.picked.emit(chip.value);
  }
}
