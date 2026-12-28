import {ChangeDetectionStrategy, Component, computed, input} from '@angular/core';
import {TranslocoPipe} from '@jsverse/transloco';
import {lineDiff} from '../../core/util/line-diff';

export function boundedDiff(before: string, after: string) {
  if (before.length + after.length > 120000) return null;
  const rows = before.split('\n').length;
  const columns = after.split('\n').length;
  return rows + columns > 4000 || rows * columns > 1000000 ? null : lineDiff(before, after);
}

@Component({
  selector: 'app-knowledge-compare',
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [TranslocoPipe],
  styleUrl: './knowledge.scss',
  styles: `
    .diff { font: .8125rem/1.6 var(--font-mono); max-height: 24rem; overflow: auto; }
    .line { display: flex; white-space: pre-wrap; }
    .line span { min-width: 1.5rem; text-align: center; }
    .add { background: var(--success-tint); }
    .del { background: var(--danger-tint); }
    @media (max-width: 640px) { .pair { grid-template-columns: minmax(0, 1fr); } }
  `,
  template: `
    <div class="stack">
      <div class="pair">
        <div><h3>{{ (draft() ? 'knowledge.current' : 'knowledge.earlier') | transloco }}</h3><pre>{{ before() }}</pre></div>
        <div><h3>{{ (draft() ? 'knowledge.mine' : 'knowledge.current') | transloco }}</h3><pre>{{ after() }}</pre></div>
      </div>
      @if (diff(); as lines) {
        <div class="diff">
          @for (line of lines; track $index) {
            <div class="line" [class.add]="line.type === 'add'" [class.del]="line.type === 'del'">
              <span>{{ line.type === 'add' ? '+' : line.type === 'del' ? '−' : '' }}</span>{{ line.text }}
            </div>
          }
        </div>
      } @else { <p class="quiet">{{ 'knowledge.diffLimit' | transloco }}</p> }
    </div>
  `,
})
export class KnowledgeCompareComponent {
  readonly before = input.required<string>();
  readonly after = input.required<string>();
  readonly draft = input(false);
  readonly diff = computed(() => boundedDiff(this.before(), this.after()));
}
