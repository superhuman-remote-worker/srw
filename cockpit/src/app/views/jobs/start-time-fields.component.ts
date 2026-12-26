import {ChangeDetectionStrategy, Component, computed, inject, input, model} from '@angular/core';
import {TranslocoPipe} from '@jsverse/transloco';
import {StartTime} from '../../core/models/scheduled-job.model';
import {I18nService} from '../../core/services/i18n.service';
import {SettingsService} from '../../core/services/settings.service';
import {browserTimezone, timezoneChoices, wallClock, wallClockInWords} from '../../core/util/zoned-time';
import {AppFormFieldComponent} from '../../ui/form-field';
import {AppInputComponent} from '../../ui/input';
import {AppSelectComponent} from '../../ui/select';

/** What is wrong with a chosen start, as a translation key. `null` when it can be planned. */
export function startTimeProblem(start: StartTime, now = new Date()): string | null {
  if (!/^\d{4}-\d\d-\d\dT\d\d:\d\d/.test(start.start_at)) return 'jobs.startLater.incomplete';
  return start.start_at.slice(0, 16) <= wallClock(now, start.timezone) ? 'jobs.startLater.past' : null;
}

/** Date, time and zone of a start, with the choice read back in words. */
@Component({
  selector: 'app-start-time-fields',
  standalone: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [TranslocoPipe, AppFormFieldComponent, AppInputComponent, AppSelectComponent],
  template: `
    <div class="fields">
      <app-form-field class="date" [label]="'jobs.startLater.date' | transloco" [forId]="idPrefix() + '-date'">
        <app-input
          type="date"
          [inputId]="idPrefix() + '-date'"
          [min]="today()"
          [value]="date()"
          [disabled]="disabled()"
          (changed)="setDate($any($event))"
        />
      </app-form-field>
      <app-form-field class="time" [label]="'jobs.startLater.time' | transloco" [forId]="idPrefix() + '-time'">
        <app-input
          type="time"
          [inputId]="idPrefix() + '-time'"
          [value]="time()"
          [disabled]="disabled()"
          (changed)="setTime($any($event))"
        />
      </app-form-field>
      <app-form-field class="zone" [label]="'jobs.startLater.timezone' | transloco" [forId]="idPrefix() + '-zone'">
        <app-select
          [inputId]="idPrefix() + '-zone'"
          [value]="start().timezone"
          [disabled]="disabled()"
          (changed)="setZone($any($event))"
        >
          @for (zone of zones(); track zone) {
            <option [value]="zone">{{ zone }}</option>
          }
        </app-select>
      </app-form-field>
    </div>
    <p class="words" [class.problem]="problem()" aria-live="polite" data-testid="start-time-words">
      @if (problem(); as key) {
        {{ key | transloco }}
      } @else {
        {{ 'jobs.startLater.words' | transloco: {time: words()} }}
      }
    </p>
  `,
  styles: [`
    :host { display: block; }
    .fields { display: flex; flex-wrap: wrap; gap: 10px 12px; }
    .date { flex: 1 1 150px; }
    .time { flex: 1 1 110px; }
    .zone { flex: 2 1 200px; min-width: 0; }
    .words { margin: 8px 0 0; font-size: 12px; color: var(--text-secondary); }
    .words.problem { color: var(--danger); }
  `],
})
export class StartTimeFieldsComponent {
  private readonly i18n = inject(I18nService);
  private readonly settings = inject(SettingsService);

  readonly start = model.required<StartTime>();
  readonly disabled = input(false);
  /** Keeps the fields' ids apart when a page shows two of these. */
  readonly idPrefix = input('start');

  readonly date = computed(() => this.start().start_at.split('T')[0] ?? '');
  readonly time = computed(() => (this.start().start_at.split('T')[1] ?? '').slice(0, 5));
  readonly today = computed(() => wallClock(new Date(), this.start().timezone).slice(0, 10));
  readonly zones = computed(() =>
    timezoneChoices([this.start().timezone, this.settings.timezone(), browserTimezone()]),
  );
  readonly problem = computed(() => startTimeProblem(this.start()));
  readonly words = computed(() => wallClockInWords(this.start().start_at, this.i18n.activeLang()));

  setDate(date: string): void {
    this.start.update((start) => ({...start, start_at: `${date}T${this.time()}`}));
  }

  setTime(time: string): void {
    this.start.update((start) => ({...start, start_at: `${this.date()}T${time}`}));
  }

  setZone(timezone: string): void {
    this.start.update((start) => ({...start, timezone}));
  }
}
