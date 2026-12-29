import {
  ChangeDetectionStrategy,
  Component,
  ElementRef,
  TemplateRef,
  afterRenderEffect,
  input,
  signal,
  viewChild,
} from '@angular/core';
import { NgTemplateOutlet } from '@angular/common';
import { TranslocoModule } from '@jsverse/transloco';
import { AppBadgeComponent } from '../../ui/badge';
import { AppButtonComponent } from '../../ui/button';
import { TalkTurn } from '../../core/audio/talk-turns';
import { CallTimelineEntry } from './live-session-timeline';

/**
 * What was said in a live talk, following the newest line until the reader
 * scrolls up. Shared by a job's call card and the talk that runs in this tab.
 */
@Component({
  selector: 'app-live-transcript',
  standalone: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [NgTemplateOutlet, TranslocoModule, AppBadgeComponent, AppButtonComponent],
  templateUrl: './live-transcript.component.html',
  styleUrl: './live-transcript.component.scss',
})
export class LiveTranscriptComponent {
  readonly timeline = input.required<readonly CallTimelineEntry[]>();
  /** Shown while there is nothing to read. */
  readonly emptyText = input('');
  /** The reader is the one who calls: "You", on the side a chat has its user. */
  readonly ownTalk = input(false);
  /** How a test of a voice shows the times of an answer. */
  readonly turnTemplate = input<TemplateRef<{ $implicit: TalkTurn }>>();
  readonly following = signal(true);
  readonly transcript = viewChild<ElementRef<HTMLElement>>('transcript');

  constructor() {
    afterRenderEffect(() => {
      this.timeline();
      const target = this.transcript()?.nativeElement;
      if (target && this.following()) target.scrollTop = target.scrollHeight;
    });
  }

  onScroll(): void {
    const target = this.transcript()?.nativeElement;
    if (target)
      this.following.set(target.scrollHeight - target.scrollTop - target.clientHeight < 48);
  }

  jumpToLatest(): void {
    this.following.set(true);
    const target = this.transcript()?.nativeElement;
    if (target) target.scrollTop = target.scrollHeight;
  }
}
