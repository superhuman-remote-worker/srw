import {ChangeDetectionStrategy, Component, computed, input, linkedSignal} from '@angular/core';
import {TranslocoPipe} from '@jsverse/transloco';
import {DiffLine, lineDiff} from '../../core/util/line-diff';
import {visibleText} from './note-draft';
import {AppButtonComponent} from '../../ui/button';

export function boundedDiff(before: string, after: string) {
  if (before.length + after.length > 120000) return null;
  const rows = before.split('\n').length;
  const columns = after.split('\n').length;
  return rows + columns > 4000 || rows * columns > 1000000 ? null : lineDiff(before, after);
}

type Row = DiffLine | {type: 'fold'; lines: DiffLine[]};

function fold(lines: DiffLine[]): Row[] {
  if (lines.every(line => line.type === 'ctx')) return [];
  const rows: Row[] = [];
  let i = 0;
  while (i < lines.length) {
    if (lines[i].type !== 'ctx') {
      rows.push(lines[i++]);
      continue;
    }
    const start = i;
    while (i < lines.length && lines[i].type === 'ctx') i++;
    const from = start === 0 ? start : start + 3;
    const to = i === lines.length ? i : i - 3;
    if (to - from >= 3) {
      rows.push(...lines.slice(start, from), {type: 'fold', lines: lines.slice(from, to)}, ...lines.slice(to, i));
    } else rows.push(...lines.slice(start, i));
  }
  return rows;
}

@Component({
  selector: 'app-knowledge-compare',
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [TranslocoPipe, AppButtonComponent],
  styleUrl: './knowledge.scss',
  styles: `
    .diff { font: .8125rem/1.6 var(--font-mono); max-height: min(40rem, 65vh); overflow: auto; }
    .line { display: flex; white-space: pre-wrap; min-height: 1lh; }
    .line span { min-width: 1.5rem; text-align: center; }
    .add { background: var(--success-tint); }
    .del { background: var(--danger-tint); }
    .legend { font-size: .8125rem; }
    .legend span { padding: .125rem .375rem; }
    app-button { display: block; margin-block: .25rem; }
    @media (max-width: 640px) { .pair { grid-template-columns: minmax(0, 1fr); } }
  `,
  template: `
    @let left = (draft() ? 'knowledge.current' : 'knowledge.earlier') | transloco;
    @let right = (draft() ? 'knowledge.mine' : 'knowledge.current') | transloco;
    @if (diff(); as lines) {
      @if (lines.length) {
        <div class="row legend"><span class="del">− {{ left }}</span><span class="add">+ {{ right }}</span></div>
        <div class="diff">
          @for (line of lines; track line) {
            @if (line.type === 'fold') {
              <app-button size="sm" variant="secondary" (clicked)="expand($index)">
                {{ 'knowledge.unchanged' | transloco:{count: line.lines.length} }}
              </app-button>
            } @else {
              <div class="line" [class.add]="line.type === 'add'" [class.del]="line.type === 'del'">
                <span>{{ line.type === 'add' ? '+' : line.type === 'del' ? '−' : '' }}</span>{{ line.text }}
              </div>
            }
          }
        </div>
      } @else { <p class="quiet">{{ (finalBreak() ? 'knowledge.finalBreak' : 'knowledge.sameText') | transloco }}</p> }
    } @else {
      <p class="quiet">{{ 'knowledge.diffLimit' | transloco }}</p>
      <div class="pair">
        <div><h3>{{ left }}</h3><pre>{{ before() }}</pre></div>
        <div><h3>{{ right }}</h3><pre>{{ after() }}</pre></div>
      </div>
    }
  `,
})
export class KnowledgeCompareComponent {
  readonly before = input.required<string>();
  readonly after = input.required<string>();
  readonly draft = input(false);
  readonly finalBreak = computed(() => {
    const before = visibleText(this.before());
    const after = visibleText(this.after());
    return before + '\n' === after || after + '\n' === before;
  });
  readonly diff = linkedSignal(() => {
    if (this.finalBreak()) return [];
    const lines = boundedDiff(visibleText(this.before()), visibleText(this.after()));
    return lines && fold(lines);
  });

  expand(index: number) {
    this.diff.update(rows => {
      const row = rows?.[index];
      return rows && row?.type === 'fold' ? [...rows.slice(0, index), ...row.lines, ...rows.slice(index + 1)] : rows;
    });
  }
}
