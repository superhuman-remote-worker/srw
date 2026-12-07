import {ChangeDetectionStrategy, Component, ElementRef, inject, input, linkedSignal} from '@angular/core';
import {TranslocoPipe} from '@jsverse/transloco';
import type {LegendEntry} from './legion-words';

let nextLegendId = 0;

/**
 * The legion's legend (§ The tooltip, the legend, the screen reader): a round
 * "i" button that opens an info card under it, with the model colours in use
 * right now and three sentences (the ring, the officer, what a dot is). A
 * second click, Escape or a click elsewhere closes it. Part of the legion's
 * component, not of the header (owner, round 4).
 *
 * `placement`: `corner` sits at the top right of the nearest positioned
 * ancestor (the New chat screen's scroller); `inline` stands in the flow at
 * the top right of the legion (the full view).
 */
@Component({
  selector: 'app-legion-legend',
  standalone: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [TranslocoPipe],
  host: {
    '[class.legend--corner]': "placement() === 'corner'",
    '[class.legend--inline]': "placement() === 'inline'",
    '(document:click)': 'onDocumentClick($event)',
    '(document:keydown.escape)': 'onEscape()',
  },
  template: `
    <button type="button" class="legend-button"
            [attr.aria-label]="'legion.legend.button' | transloco"
            [attr.aria-expanded]="open()" [attr.aria-controls]="cardId"
            (click)="toggle()">
      <svg viewBox="0 0 16 16" aria-hidden="true">
        <circle cx="8" cy="8" r="6.5" class="legend-glyph-ring" />
        <path d="M8 7.2 V11.2" class="legend-glyph-stem" />
        <circle cx="8" cy="4.9" r="0.9" class="legend-glyph-dot" />
      </svg>
    </button>
    @if (open()) {
      <div class="legend-card" [id]="cardId" role="region" [attr.aria-label]="'legion.legend.title' | transloco">
        @if (entries().length > 0) {
          <ul class="legend-models">
            @for (entry of entries(); track entry.id) {
              <li>
                <span class="legend-swatch" [style.background]="entry.paint" aria-hidden="true"></span>
                <span class="legend-model">{{ entry.label }}@if (entry.maker) {<span class="legend-maker"> · {{ entry.maker }}</span>}</span>
              </li>
            }
          </ul>
        }
        <p class="legend-line">
          <span class="legend-sample" aria-hidden="true"><span class="legend-sample-ring"></span></span>
          {{ 'legion.legend.ring' | transloco }}
        </p>
        <p class="legend-line">{{ 'legion.legend.officer' | transloco }}</p>
        <p class="legend-line">{{ 'legion.legend.dots' | transloco }}</p>
      </div>
    }
  `,
  styleUrl: './legion-legend.component.scss',
})
export class LegionLegendComponent {
  private readonly host = inject<ElementRef<HTMLElement>>(ElementRef);

  /** The models in the read, already named and painted. */
  entries = input<LegendEntry[]>([]);
  placement = input<'corner' | 'inline'>('corner');
  /** Open on first render (the full view shows its legend open). */
  initiallyOpen = input<boolean>(false);

  readonly open = linkedSignal(() => this.initiallyOpen());
  protected readonly cardId = `legion-legend-${++nextLegendId}`;

  toggle(): void {
    this.open.update((open) => !open);
  }

  close(): void {
    this.open.set(false);
  }

  protected onDocumentClick(event: Event): void {
    if (!this.open()) return;
    const target = event.target as Node | null;
    if (target && this.host.nativeElement.contains(target)) return;
    this.close();
  }

  protected onEscape(): void {
    if (this.open()) this.close();
  }
}
