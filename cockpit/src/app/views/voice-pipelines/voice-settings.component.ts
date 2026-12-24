import {ChangeDetectionStrategy, Component, input, output} from '@angular/core';
import {VoiceChoices} from '../../core/models/voice.model';
import {VoiceSettingComponent} from './voice-setting.component';
import {VoiceDraft, VoiceErrors, VoiceSetting, countsUnset, valueAt, withValue} from './voice-stages';

/** Some settings of a pipeline beside each other; lists and long texts get the whole width. */
@Component({
  selector: 'app-voice-settings',
  standalone: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [VoiceSettingComponent],
  template: `
    @for (setting of settings(); track setting.path) {
      <app-voice-setting [class.wide]="wide(setting)" [setting]="setting" [value]="value(setting)" [counts]="counts(setting)"
        [error]="errors()[setting.path] ?? ''" [readOnly]="readOnly()" (changed)="set(setting, $event)" />
    }
  `,
  styles: [`
    :host { display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); gap: 0.75rem 1rem; align-items: start; }
    .wide { grid-column: 1 / -1; }
    @media (width <= 768px) { :host { grid-template-columns: minmax(0, 1fr); } }
  `],
})
export class VoiceSettingsComponent {
  readonly settings = input.required<readonly VoiceSetting[]>();
  readonly choices = input.required<VoiceChoices>();
  readonly engine = input.required<VoiceDraft>();
  readonly readOnly = input(false);
  readonly errors = input<VoiceErrors>({});
  readonly changed = output<VoiceDraft>();

  protected wide({node}: VoiceSetting): boolean {
    return node.kind === 'list' || node.kind === 'text';
  }

  protected value({path}: VoiceSetting): unknown {
    return valueAt(this.engine(), path);
  }

  protected counts(setting: VoiceSetting): unknown {
    return countsUnset(this.choices(), this.engine(), setting);
  }

  protected set({path}: VoiceSetting, value: unknown): void {
    this.changed.emit(withValue(this.engine(), path, value));
  }
}
