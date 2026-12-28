import {ChangeDetectionStrategy, Component, computed, input} from '@angular/core';
import {RouterLink} from '@angular/router';
import {TranslocoPipe} from '@jsverse/transloco';
import type {WorkMemory} from '../../core/models/api.model';
import {memoryLink} from '../../core/services/project-memories.service';

/** Whose memory a session or a job has, with the way to what it remembers.
 *  A deleted one keeps its name and says so. */
@Component({
  selector: 'app-memory-name',
  standalone: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [RouterLink, TranslocoPipe],
  template: `
    @if (memory(); as who) {
      @if (link(); as to) {
        <a [routerLink]="to.commands" [queryParams]="to.queryParams"
           [title]="'memoryPick.summary' | transloco: {name: who.name}">{{ who.name }}</a>
      } @else if (!who.deleted) {
        {{ who.name }}
      } @else {
        <span [title]="'memoryPick.wasDeleted' | transloco">{{ 'memoryPick.deleted' | transloco: {name: who.name} }}</span>
      }
    }
  `,
  styles: [`
    :host { min-width: 0; overflow-wrap: anywhere; }
    a { color: var(--accent-color); text-decoration: none; }
    a:hover { text-decoration: underline; text-underline-offset: 0.2em; }
    a:focus-visible { outline: none; border-radius: var(--radius-tag); box-shadow: 0 0 0 3px var(--ring); }
    span { color: var(--text-muted); }
  `],
})
export class MemoryNameComponent {
  readonly memory = input<WorkMemory | null>(null);
  readonly projectId = input<string | null>(null);
  readonly link = computed(() => {
    const memory = this.memory();
    const project = this.projectId();
    return memory && !memory.deleted && project ? memoryLink(project, memory.id) : null;
  });
}
