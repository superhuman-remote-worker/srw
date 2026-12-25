import {ChangeDetectionStrategy, Component, DestroyRef, computed, effect, inject, input, output, signal} from '@angular/core';
import {toSignal} from '@angular/core/rxjs-interop';
import {TranslocoPipe, TranslocoService} from '@jsverse/transloco';
import {TalkTurn} from '../../core/audio/talk-turns';
import {VoiceLive} from '../../core/models/voice.model';
import {LiveTalkService} from '../../core/services/live-talk.service';
import {AppBadgeComponent} from '../../ui/badge';
import {AppButtonComponent} from '../../ui/button';
import {talkTimeline} from '../jobs/live-session-timeline';
import {LiveTranscriptComponent} from '../jobs/live-transcript.component';

/** The stages of an answer, in their order. */
const STAGES = [['turn', 'turnMs'], ['hearing', 'hearingMs'], ['model', 'modelMs'], ['voice', 'voiceMs']] as const;

/**
 * Talk with a voice as it stands in its form, and see how long each answer took
 * (browser_live_talk.md §4.11 step 3). It is the one talk of this tab: the bar
 * above the page shows its state, mutes and ends it. Here stands what was said,
 * with the times under each answer. The talk ends when the form is left.
 */
@Component({
  selector: 'app-voice-talk-test',
  standalone: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [TranslocoPipe, AppBadgeComponent, AppButtonComponent, LiveTranscriptComponent],
  template: `
    <h2>{{ 'voicePipelines.talk.title' | transloco }}</h2>
    <p>{{ 'voicePipelines.talk.hint' | transloco }}</p>
    <div class="start">
      @if (running()) {
        <app-button class="end" variant="danger" (clicked)="talks.end()">{{ 'liveTalk.end' | transloco }}</app-button>
      } @else {
        <app-button class="begin" variant="primary" [disabled]="disabled() || talks.active()" (clicked)="start()">
          {{ (talk() ? 'voicePipelines.talk.again' : 'voicePipelines.talk.start') | transloco }}
        </app-button>
        @if (talks.active()) { <span class="note">{{ 'liveTalk.oneAtATime' | transloco }}</span> }
      }
    </div>
    @if (talk(); as talk) {
      @if (changed()) { <p class="note changed" role="status">{{ 'voicePipelines.talk.changed' | transloco }}</p> }
      @if (talk.test) {
        <app-live-transcript [ownTalk]="true" [timeline]="timeline()" [emptyText]="'voicePipelines.talk.empty' | transloco" [turnTemplate]="times" />
        @if (measuredHere()) { <p class="note measured">{{ 'voicePipelines.talk.measuredHere' | transloco }}</p> }
      }
    }

    <ng-template #times let-turn>
      <div class="turn">
        <app-badge size="xs" [tone]="turn.delegated ? 'info' : 'neutral'">
          {{ (turn.delegated ? 'voicePipelines.talk.asked' : 'voicePipelines.talk.alone') | transloco }}
        </app-badge>
        @if (turn.firstMs !== null) { <span class="first">{{ 'voicePipelines.talk.first' | transloco: {time: seconds(turn.firstMs)} }}</span> }
        @if (turn.answerMs !== null) {
          <span class="answer">{{ 'voicePipelines.talk.answer' | transloco: {time: seconds(turn.answerMs), wait: wait()} }}</span>
        }
        @if (stages(turn); as stages) {
          <details (toggle)="$any($event.target).scrollIntoView({block: 'nearest'})">
            <summary>{{ 'voicePipelines.talk.why' | transloco }}</summary>
            <dl>
              @for (stage of stages; track stage.name) {
                <div [class.part]="stage.name === 'hearing'">
                  <dt>{{ 'voicePipelines.talk.stage.' + stage.name | transloco }}</dt>
                  <dd>{{ 'voicePipelines.talk.seconds' | transloco: {time: seconds(stage.ms, 2)} }}</dd>
                </div>
              }
            </dl>
          </details>
        }
      </div>
    </ng-template>
  `,
  styles: [`
    :host { display: flex; flex-direction: column; gap: 0.75rem; min-width: 0; }
    h2 { margin: 0; font-size: 1rem; }
    p { margin: 0; color: var(--text-secondary); font-size: 0.875rem; overflow-wrap: anywhere; }
    .start { display: flex; flex-wrap: wrap; align-items: center; gap: 0.5rem 0.75rem; }
    .note { color: var(--text-secondary); font-size: 0.8rem; }
    app-live-transcript { border: 1px solid var(--border-hairline); border-radius: var(--radius-surface); }
    .turn { display: flex; flex-wrap: wrap; align-items: center; gap: 0.25rem 0.75rem; font-size: 0.8rem; color: var(--text-secondary); font-variant-numeric: tabular-nums; }
    .answer { min-width: 0; overflow-wrap: anywhere; }
    details { flex: 1 0 100%; }
    summary { display: inline-block; cursor: pointer; color: var(--accent-color); }
    summary:focus-visible { outline: 2px solid var(--accent-color); outline-offset: 2px; }
    dl { margin: 0.25rem 0 0; display: flex; flex-direction: column; gap: 0.25rem; max-width: 26rem; }
    dl > div { display: flex; justify-content: space-between; gap: 1rem; }
    dt { min-width: 0; overflow-wrap: anywhere; }
    dd { margin: 0; white-space: nowrap; }
    .part dt { padding-left: 1rem; }
    @media (width <= 768px) { summary { min-height: 44px; line-height: 44px; } }
  `],
})
export class VoiceTalkTestComponent {
  readonly talks = inject(LiveTalkService);
  private readonly transloco = inject(TranslocoService);
  private readonly language = toSignal(this.transloco.langChanges$, {initialValue: this.transloco.getActiveLang()});

  /** The block of the voice as the form has it now. */
  readonly live = input.required<VoiceLive>();
  /** The form knows itself that this voice cannot speak yet. */
  readonly disabled = input(false);
  /** What of the draft the server refused: its path (`live.engine.voice`) and the reason. */
  readonly refused = output<{field: string; message: string}>();

  /** What the talk was started with. */
  private readonly started = signal('');
  /** The tab's talk, when it is a test. */
  readonly talk = computed(() => {
    const talk = this.talks.talk();
    return talk && talk.automationId === null ? talk : null;
  });
  readonly running = computed(() => !!this.talk() && this.talks.active());
  readonly changed = computed(() => !!this.talk()?.test && JSON.stringify(this.live()) !== this.started());
  readonly timeline = computed(() => talkTimeline(this.talks.lines(), this.talks.turns()));
  /** GPT-Live: the times are this page's, and there are no stages. */
  readonly measuredHere = computed(() => this.talks.turns().some((turn) => !turn.stages));
  /** How long the test's stand-in for the agent waits. */
  readonly wait = computed(() => this.number(this.talk()?.test?.delayS ?? 0, 0, 1));

  constructor() {
    effect(() => {
      const talk = this.talk();
      if (talk?.phase === 'failed' && talk.field) this.refused.emit({field: talk.field, message: talk.outcome});
    });
    inject(DestroyRef).onDestroy(() => {
      if (!this.talk()) return;
      this.talks.end();
      this.talks.dismiss();
    });
  }

  start(): void {
    const live = this.live();
    this.started.set(JSON.stringify(live));
    void this.talks.tryVoice(live, this.transloco.translate('voicePipelines.talk.name'));
  }

  seconds(ms: number, digits = 1): string {
    return this.number(ms / 1000, digits);
  }

  stages(turn: TalkTurn): {name: string; ms: number}[] | null {
    const known = turn.stages;
    if (!known) return null;
    const all = [...STAGES.map(([name, key]) => ({name: name as string, ms: known[key]})), {name: 'page', ms: turn.pageMs}];
    return all.filter((stage): stage is {name: string; ms: number} => stage.ms !== null);
  }

  private number(value: number, least: number, most = least): string {
    return new Intl.NumberFormat(this.language(), {minimumFractionDigits: least, maximumFractionDigits: most}).format(value);
  }
}
