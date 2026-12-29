import {ChangeDetectionStrategy, Component, DestroyRef, Injector, inject, input, output, signal} from '@angular/core';
import {takeUntilDestroyed} from '@angular/core/rxjs-interop';
import {TranslocoPipe} from '@jsverse/transloco';
import {ErrorMessageService} from '../../core/services/error-message.service';
import {
  MEMORY_NAME_LENGTH,
  ProjectMemoriesService,
  ProjectMemory,
  takenMemory,
} from '../../core/services/project-memories.service';
import {AppButtonComponent} from '../../ui/button';
import {AppInputComponent} from '../../ui/input';

/** Making one memory: the name being typed, and what the server said to it.
 *  Its host keeps it, so that a form knows of a name that is not made yet. */
export class NewMemory {
  readonly name = signal('');
  readonly busy = signal(false);
  readonly error = signal('');
  /** The memory that has the name already. */
  readonly taken = signal<{id: string; name: string} | null>(null);

  constructor(private readonly injector: Injector) {}

  type(name: string): void {
    this.name.set(name);
    this.error.set('');
    this.taken.set(null);
  }

  /** Asks for it, empty or as a copy; `made` gets the answer. */
  create(projectId: string, copyOf: string | null, made: (memory: ProjectMemory) => void): void {
    const name = this.name().trim();
    if (!name || this.busy()) return;
    this.busy.set(true);
    this.error.set('');
    this.taken.set(null);
    this.injector.get(ProjectMemoriesService).create(projectId, name, copyOf)
      .pipe(takeUntilDestroyed(this.injector.get(DestroyRef)))
      .subscribe({
        next: (memory) => {
          this.busy.set(false);
          this.name.set('');
          made(memory);
        },
        error: (err) => {
          this.busy.set(false);
          const taken = takenMemory(err);
          if (taken) this.taken.set(taken);
          else this.error.set(this.injector.get(ErrorMessageService).translate(err, 'projectMemories.new.failed'));
        },
      });
  }
}

/**
 * The name of a new memory, asked for in place. A taken name is no dead end:
 * the memory that has it is offered instead (`takenKey` says what for).
 */
@Component({
  selector: 'app-new-memory',
  standalone: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [TranslocoPipe, AppButtonComponent, AppInputComponent],
  template: `
    <!-- Enter makes the memory; it must not send the form around this. -->
    <div class="new-memory" data-testid="new-memory"
         (keydown.enter)="$event.preventDefault(); $event.stopPropagation(); create()"
         (keydown.escape)="$event.stopPropagation(); cancelled.emit()">
      <app-input
        size="sm"
        [value]="form().name()"
        (valueChange)="form().type($event)"
        [disabled]="form().busy()"
        [maxLength]="nameLength"
        [invalid]="!!form().taken() || !!form().error()"
        [placeholder]="'projectMemories.new.placeholder' | transloco"
        [ariaLabel]="'projectMemories.new.name' | transloco"
      />
      <app-button size="sm" variant="primary" [loading]="form().busy()" [disabled]="!form().name().trim()"
                  (clicked)="create()">
        {{ (copyOf() ? 'projectMemories.new.copy' : 'projectMemories.new.create') | transloco }}
      </app-button>
      <app-button size="sm" variant="ghost" [disabled]="form().busy()" (clicked)="cancelled.emit()">
        {{ 'common.cancel' | transloco }}
      </app-button>
      @if (form().taken(); as taken) {
        <p class="note" role="alert" data-testid="memory-name-taken">
          <span>{{ 'projectMemories.new.taken' | transloco: {name: taken.name} }}</span>
          <app-button size="sm" variant="secondary" (clicked)="existing.emit(taken)">
            {{ takenKey() | transloco }}
          </app-button>
        </p>
      } @else if (form().error(); as message) {
        <p class="note" role="alert">{{ message }}</p>
      }
    </div>
  `,
  styles: [`
    :host { display: block; min-width: 0; }
    .new-memory { display: flex; flex-wrap: wrap; align-items: center; gap: 8px; }
    app-input { flex: 1 1 12rem; min-width: 0; }
    .note {
      flex: 1 1 100%;
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      gap: 8px;
      margin: 0;
      color: var(--danger-text, var(--text-primary));
      font-size: 13px;
      line-height: 1.45;
    }
    @media (max-width: 768px) {
      app-input { flex-basis: 100%; }
    }
    .note span { min-width: 0; overflow-wrap: anywhere; }
  `],
})
export class NewMemoryComponent {
  readonly form = input.required<NewMemory>();
  readonly projectId = input.required<string>();
  /** The memory whose text the new one starts with, by ID. */
  readonly copyOf = input<string | null>(null);
  /** The button that offers the memory with the taken name. */
  readonly takenKey = input('projectMemories.new.openTaken');

  readonly made = output<ProjectMemory>();
  readonly existing = output<{id: string; name: string}>();
  readonly cancelled = output<void>();
  readonly nameLength = MEMORY_NAME_LENGTH;

  create(): void {
    this.form().create(this.projectId(), this.copyOf(), (memory) => this.made.emit(memory));
  }
}
