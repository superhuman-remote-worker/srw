import { ChangeDetectionStrategy, Component, computed, effect, inject, signal } from '@angular/core';
import { RouterLink } from '@angular/router';
import { TranslocoPipe } from '@jsverse/transloco';
import { LiveTalkService } from '../../core/services/live-talk.service';
import { AppBadgeComponent } from '../../ui/badge';
import { AppButtonComponent } from '../../ui/button';
import { AppIconComponent } from '../../ui/icon';
import { AppIconButtonComponent } from '../../ui/icon-button';
import { TranscriptBubble, clockTime } from '../../views/jobs/live-session-timeline';
import { LiveTranscriptComponent } from '../../views/jobs/live-transcript.component';

const STATE_ICONS = { listening: 'hearing', thinking: 'more_horiz', speaking: 'graphic_eq' };

/**
 * The live talk of this tab, on every page: who one talks to, what the voice
 * does, mute, interrupt, end, and what was said. It stands above the page and
 * takes its room from it, so it never covers a chat's composer; only the
 * transcript lies over the page. Without a talk it is not there.
 */
@Component({
  selector: 'app-live-talk-bar',
  standalone: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [
    RouterLink,
    TranslocoPipe,
    AppBadgeComponent,
    AppButtonComponent,
    AppIconComponent,
    AppIconButtonComponent,
    LiveTranscriptComponent,
  ],
  templateUrl: './live-talk-bar.component.html',
  styleUrl: './live-talk-bar.component.scss',
})
export class LiveTalkBarComponent {
  readonly live = inject(LiveTalkService);
  readonly transcriptOpen = signal(false);
  private readonly now = signal(Date.now());

  /** The key of what the voice does; a muted microphone is worth more than "listening". */
  readonly status = computed(() => {
    if (this.live.talk()?.phase === 'connecting') return 'liveTalk.state.connecting';
    const state = this.live.state();
    return `liveTalk.state.${state === 'listening' && this.live.muted() ? 'muted' : state}`;
  });
  readonly icon = computed(() => {
    const phase = this.live.talk()?.phase;
    if (phase === 'connecting') return 'call';
    if (phase === 'failed' || phase === 'ended') return 'call_end';
    const state = this.live.state();
    return state === 'listening' && this.live.muted() ? 'mic_off' : STATE_ICONS[state];
  });
  readonly duration = computed(() => {
    const talk = this.live.talk();
    if (!talk?.startedAt) return null;
    return clockTime(Math.max(0, (talk.endedAt ?? this.now()) - talk.startedAt) / 1000);
  });
  /** How loud the one is whose turn it is, 0 to 1. Speech is quiet as a number; the root spreads it. */
  readonly loudness = computed(() => {
    const { input, voice } = this.live.level();
    return Math.min(1, Math.sqrt(this.live.state() === 'speaking' ? voice : input) * 1.6);
  });
  readonly timeline = computed<TranscriptBubble[]>(() => {
    const bubbles: TranscriptBubble[] = [];
    this.live.lines().forEach(({ speaker, text }, id) => {
      const who = speaker === 'user' ? 'caller' : 'assistant';
      const last = bubbles.at(-1);
      // The gateway sends sentences; one that goes on from the last begins with the space between.
      if (last?.speaker === who && /^\s/.test(text)) last.text += text;
      else bubbles.push({ type: 'transcript', id, speaker: who, text: text.trimStart() });
    });
    return bubbles;
  });
  readonly panelShown = computed(
    () => this.transcriptOpen() && (this.live.talk()?.phase === 'talking' || this.timeline().length > 0),
  );

  constructor() {
    effect((onCleanup) => {
      if (this.live.talk()?.phase !== 'talking') return;
      this.now.set(Date.now());
      const timer = setInterval(() => this.now.set(Date.now()), 1000);
      onCleanup(() => clearInterval(timer));
    });
  }
}
