import {
  afterRenderEffect,
  ChangeDetectionStrategy,
  Component,
  computed,
  DestroyRef,
  ElementRef,
  inject,
  input,
  linkedSignal,
  signal,
  viewChild,
} from '@angular/core';
import {TranslocoPipe} from '@jsverse/transloco';

/**
 * What the job was asked to do. A task can be a line or several pages, so it
 * opens cut to three lines (two in a low window), and offers the rest only when something is cut.
 */
@Component({
  selector: 'app-job-result-task',
  standalone: true,
  imports: [TranslocoPipe],
  changeDetection: ChangeDetectionStrategy.OnPush,
  template: `
    <p #body class="text" [class.text--cut]="!open()">{{ open() ? text() : short() }}</p>
    @if (cut() || open()) {
      <button type="button" class="more" [attr.aria-expanded]="open()" (click)="open.set(!open())">
        {{ (open() ? 'jobResult.task.less' : 'jobResult.task.more') | transloco }}
      </button>
    }
  `,
  styles: `
    :host { display: block; max-width: 84ch; }
    .text { margin: 0; color: var(--text-secondary); font-size: 0.9375rem; line-height: 1.55; white-space: pre-wrap; overflow-wrap: anywhere; }
    .text--cut { display: -webkit-box; overflow: hidden; -webkit-box-orient: vertical; -webkit-line-clamp: 3; }
    .more { min-height: 28px; padding: 0; border: 0; background: none; color: color-mix(in srgb, var(--accent-color) 65%, var(--text-primary)); font: inherit; font-size: 0.8125rem; text-decoration: underline; text-decoration-thickness: 1px; text-underline-offset: 3px; cursor: pointer; }
    .more:focus-visible { outline: 2px solid var(--accent-color); outline-offset: 2px; border-radius: var(--radius-tag); }
    @media (max-height: 800px) { .text--cut { -webkit-line-clamp: 2; } }
    @container result (max-width: 860px) { .more { min-height: 36px; } }
  `,
})
export class JobResultTaskComponent {
  readonly text = input.required<string>();

  /** Another task starts cut again. */
  readonly open = linkedSignal<string, boolean>({source: this.text, computation: () => false});
  /** Cut, it has no blank lines: they would use up the few. */
  readonly short = computed(() => this.text().replace(/\n\s*\n/g, '\n'));
  readonly cut = signal(false);
  private readonly body = viewChild.required<ElementRef<HTMLElement>>('body');

  constructor() {
    const observer = new ResizeObserver(() => this.measure());
    afterRenderEffect(() => {
      this.text();
      observer.observe(this.body().nativeElement);
      this.measure();
    });
    inject(DestroyRef).onDestroy(() => observer.disconnect());
  }

  private measure(): void {
    if (this.open()) return;
    const body = this.body().nativeElement;
    this.cut.set(body.scrollHeight > body.clientHeight + 1);
  }
}
