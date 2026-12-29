import {ChangeDetectionStrategy, Component, computed, inject, input, output} from '@angular/core';
import {TranslocoPipe, TranslocoService} from '@jsverse/transloco';
import {LiveTalkService} from '../../core/services/live-talk.service';
import {VoiceTestRun, VoiceTestService} from '../../core/services/voice-test.service';
import {AppButtonComponent} from '../../ui/button';
import {failureText, refusalText, textOf} from './voice-test-texts';
import {refusedAt} from './voice-tests';

/** Starts and stops a test in writing, and says how it ended or why it did not begin. */
@Component({
  selector: 'app-voice-test-control',
  standalone: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [TranslocoPipe, AppButtonComponent],
  template: `
    <div class="start">
      @if (run()?.active()) {
        <app-button class="end" variant="danger" (clicked)="run()!.stop()">{{ 'voicePipelines.test.stop' | transloco }}</app-button>
        <span class="progress">{{ progress() || ('voicePipelines.test.starting' | transloco) }}</span>
      } @else {
        <app-button class="begin" variant="secondary" [disabled]="disabled() || !!waits()" (clicked)="began.emit()">
          {{ (run() ? again() : start()) }}
        </app-button>
        @if (waits(); as why) { <span class="waits">{{ why | transloco }}</span> }
        @else { <ng-content /> }
      }
    </div>
    @if (refused(); as why) { <p class="refused" role="alert">{{ why }}</p> }
    <div role="status">
      @if (ended(); as text) { <p class="ended">{{ text }}</p> }
      @if (run()?.finished() && result()) { <p class="result">{{ result() }}</p> }
      @if (changed() && run()?.finished()) { <p class="changed">{{ 'voicePipelines.test.changed' | transloco }}</p> }
    </div>
    @if (run()?.finished() && notTested(); as what) {
      <p class="not-tested">{{ 'voicePipelines.test.notTested' | transloco: {what} }}</p>
    }
  `,
  styles: [`
    :host { display: flex; flex-direction: column; gap: 0.5rem; min-width: 0; }
    .start { display: flex; flex-wrap: wrap; align-items: center; gap: 0.5rem 0.75rem; }
    .start, p { font-size: 0.875rem; color: var(--text-secondary); overflow-wrap: anywhere; }
    .start > span { min-width: 0; font-variant-numeric: tabular-nums; }
    p { margin: 0; }
    [role='status'] { display: flex; flex-direction: column; gap: 0.5rem; }
    /* Without room, but there for what will be said in it. */
    [role='status']:empty { position: absolute; }
    .refused, .changed { padding: 0.5rem 0.75rem; border-radius: var(--radius-control); color: var(--text-primary); }
    .refused { background: var(--danger-tint); }
    .changed { background: var(--info-tint); }
    .ended, .result { color: var(--text-primary); }
    .not-tested { font-size: 0.8rem; }
  `],
})
export class VoiceTestControlComponent {
  private readonly transloco = inject(TranslocoService);
  private readonly talks = inject(LiveTalkService);
  private readonly tests = inject(VoiceTestService);

  readonly run = input<VoiceTestRun | null>(null);
  readonly start = input.required<string>();
  readonly again = input.required<string>();
  readonly disabled = input(false);
  /** How far it is. */
  readonly progress = input('');
  /** What came of it, once it is over. */
  readonly result = input('');
  /** The form is not what was tested or refused any more. */
  readonly changed = input(false);
  readonly began = output<void>();

  /** One at a time, and none beside a talk with the draft: both use the same servers. */
  protected readonly waits = computed(() => {
    if (this.tests.running()) return 'voicePipelines.test.otherRuns';
    return this.talks.active() && this.talks.talk()?.automationId === null ? 'voicePipelines.test.talkOn' : null;
  });

  // Read in the template, so that they follow the language.
  protected refused(): string {
    const refusal = this.changed() ? null : this.run()?.refusal();
    if (!refusal) return '';
    return refusedAt(refusal.field) ? this.transloco.translate('voicePipelines.test.refused.marked') : refusalText(this.transloco, refusal);
  }

  /** Why it ended before its end. */
  protected ended(): string {
    const [run, last] = [this.run(), this.run()?.finished()];
    if (!run || !last) return '';
    const early = last.reason === 'done' ? '' : textOf(this.transloco, `voicePipelines.test.ended.${last.reason}`);
    const why = last.kind ? failureText(this.transloco, last.kind, last.stage ?? 'llm', run.live) : '';
    return [early, why].filter(Boolean).join(' ');
  }

  protected notTested(): string {
    const parts = (this.run()?.started()?.not_tested ?? []).map((part) => textOf(this.transloco, `voicePipelines.test.part.${part}`));
    return new Intl.ListFormat(this.transloco.getActiveLang()).format(parts.filter((part) => part !== null));
  }
}
