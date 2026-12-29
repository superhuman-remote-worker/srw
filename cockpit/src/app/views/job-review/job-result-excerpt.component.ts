import {
  afterRenderEffect,
  ChangeDetectionStrategy,
  Component,
  DestroyRef,
  ElementRef,
  inject,
  input,
  model,
  signal,
  viewChild,
} from '@angular/core';

/**
 * The start of a text under its heading, with the way to the rest beside the
 * heading: a task or a summary can be a line or several pages. The rest is
 * offered when `more` says that there is some, or when the start itself takes
 * more lines than fit.
 */
@Component({
  selector: 'app-job-result-excerpt',
  standalone: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
  template: `
    <div class="head">
      <ng-content select="h2, h3" />
      @if (more() || cut() || open()) {
        <button type="button" class="toggle" [attr.aria-expanded]="open()" (click)="open.set(!open())">{{ open() ? lessLabel() : moreLabel() }}</button>
      }
    </div>
    <div #body class="excerpt-body" [class.excerpt-body--cut]="!open()"><ng-content /></div>
  `,
  styles: `
    :host { display: block; min-width: 0; }
    .head { display: flex; flex-wrap: wrap; align-items: baseline; gap: 0 14px; margin-bottom: 4px; }
    .excerpt-body--cut { display: -webkit-box; overflow: hidden; -webkit-box-orient: vertical; -webkit-line-clamp: var(--excerpt-lines, 3); }
    .toggle { min-height: 24px; padding: 0; border: 0; background: none; color: color-mix(in srgb, var(--accent-color) 65%, var(--text-primary)); font: inherit; font-size: 0.8125rem; text-decoration: underline; text-decoration-thickness: 1px; text-underline-offset: 3px; cursor: pointer; }
    .toggle:focus-visible { outline: 2px solid var(--accent-color); outline-offset: 2px; border-radius: var(--radius-tag); }
    @container result (max-width: 860px) { .toggle { min-height: 32px; } }
  `,
})
export class JobResultExcerptComponent {
  /** The whole text: a change of it may change what fits. */
  readonly text = input.required<string>();
  readonly more = input(false);
  readonly moreLabel = input.required<string>();
  readonly lessLabel = input.required<string>();
  readonly open = model(false);

  readonly cut = signal(false);
  private readonly body = viewChild.required<ElementRef<HTMLElement>>('body');

  constructor() {
    const observer = new ResizeObserver(() => this.measure());
    afterRenderEffect(() => {
      this.text();
      this.open();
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
