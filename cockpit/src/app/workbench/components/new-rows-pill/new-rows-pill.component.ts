import { ChangeDetectionStrategy, Component, input, output } from '@angular/core';
import type { LiveEdge } from '../../../core/services/keyset-trace';

/**
 * The "N new" button of a list that follows a running job. It shows while
 * rows arrived that the reader has not seen because they scrolled away from
 * the live end, sits at that edge of the list, and takes them there.
 *
 * The parent positions it: it is `position: absolute` inside the list's
 * `position: relative` container.
 */
@Component({
  selector: 'app-new-rows-pill',
  standalone: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
  template: `
    <button type="button" class="pill" (click)="clicked.emit()">
      <span class="arrow" aria-hidden="true">{{ edge() === 'top' ? '↑' : '↓' }}</span>
      {{ label() }}
    </button>
  `,
  styles: [
    `
      :host {
        position: absolute;
        left: 0;
        right: 0;
        display: flex;
        justify-content: center;
        pointer-events: none;
        z-index: 5;
      }

      :host([data-edge='top']) {
        top: var(--new-rows-pill-top, 48px);
      }

      :host([data-edge='bottom']) {
        bottom: var(--new-rows-pill-bottom, 12px);
      }

      .pill {
        pointer-events: auto;
        display: inline-flex;
        align-items: center;
        gap: 6px;
        padding: 5px 12px;
        border: 1px solid var(--accent-color);
        border-radius: var(--radius-pill);
        background: var(--accent-color);
        color: var(--on-accent);
        font-size: 11px;
        font-family: inherit;
        font-weight: 600;
        line-height: 1.4;
        cursor: pointer;
        box-shadow: var(--shadow-md);
      }

      .pill:hover {
        background: var(--accent-hover);
        border-color: var(--accent-hover);
      }

      .pill:focus-visible {
        outline: 2px solid var(--ring, var(--accent-color));
        outline-offset: 2px;
      }

      .arrow {
        font-size: 12px;
      }
    `,
  ],
  host: {
    '[attr.data-edge]': 'edge()',
  },
})
export class NewRowsPillComponent {
  /** The edge of the list the new rows are at. */
  readonly edge = input.required<LiveEdge>();
  /** The button's text, for example "12 new". */
  readonly label = input.required<string>();

  readonly clicked = output<void>();
}
