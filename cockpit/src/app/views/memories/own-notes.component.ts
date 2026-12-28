import {ChangeDetectionStrategy, Component, DestroyRef, computed, effect, inject, input, model, signal, untracked} from '@angular/core';
import {takeUntilDestroyed, toObservable} from '@angular/core/rxjs-interop';
import {TranslocoPipe} from '@jsverse/transloco';
import {of, switchMap} from 'rxjs';
import {ApiService} from '../../core/services/api.service';
import {CapabilitiesService} from '../../core/services/capabilities.service';
import {PersonalMemoryService} from '../../core/services/personal-memory.service';
import {AppSwitchComponent} from '../../ui/switch';

/**
 * New Session: whether the user's own notes (Settings → Memory) and their
 * earlier sessions go along. They do by themselves, where they are on; this
 * leaves them out of one session. Nothing shows where they would not go
 * along anyway, so that the switch never promises what does not happen.
 */
@Component({
  selector: 'app-own-notes',
  standalone: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [TranslocoPipe, AppSwitchComponent],
  template: `
    @switch (state()) {
      @case ('on') {
        <div class="own-notes" data-testid="own-notes">
          <app-switch size="sm" [checked]="along()" [disabled]="disabled()" (changed)="along.set($event)"
            [ariaLabel]="'memoryPick.ownNotes' | transloco" />
          <span class="text">
            <span class="name">{{ 'memoryPick.ownNotes' | transloco }}</span>
            <span class="hint">{{ (along() ? 'memoryPick.ownNotesOn' : 'memoryPick.ownNotesOff') | transloco }}</span>
          </span>
        </div>
      }
      @case ('project-off') {
        <p class="hint" data-testid="own-notes-project-off">{{ 'chat.personalMemoryOff' | transloco }}</p>
      }
      @case ('unknown') {
        <p class="hint" data-testid="own-notes-unknown">{{ 'memoryPick.ownNotesMaybe' | transloco }}</p>
      }
    }
  `,
  styles: [`
    :host { display: block; min-width: 0; }
    :host:empty { display: none; }
    .own-notes { display: flex; align-items: center; gap: 10px; padding: 4px 10px; }
    .text { display: flex; flex-direction: column; gap: 1px; min-width: 0; }
    .name { font-size: 13px; font-weight: 500; color: var(--text-primary); }
    .hint { margin: 0; font-size: 12px; line-height: 1.45; color: var(--text-secondary); }
    p.hint { padding: 4px 10px; }
  `],
})
export class OwnNotesComponent {
  private readonly capabilities = inject(CapabilitiesService);
  private readonly memory = inject(PersonalMemoryService);
  private readonly api = inject(ApiService);

  readonly projectId = input<string | null>(null);
  readonly disabled = input(false);
  /** Whether they go along. Only `false` is sent: left out, they do. */
  readonly along = model(true);

  /** The user's own switch and vault; null until read. */
  private readonly own = signal<'on' | 'off' | 'unknown' | null>(null);
  /** The project whose owner turned personal memory off, if it is one. */
  private readonly closedProject = signal<string | null>(null);

  readonly state = computed<'on' | 'project-off' | 'unknown' | null>(() => {
    const own = this.own();
    if (own === null || own === 'off') return null;
    if (this.projectId() && this.projectId() === this.closedProject()) return 'project-off';
    return own;
  });

  constructor() {
    // Read once the installation is known to have personal memory at all.
    effect(() => {
      if (!this.capabilities.personalMemoryAvailable()) return;
      untracked(() => {
        if (this.own() !== null) return;
        this.memory.get().then(
          (note) => this.own.set(note.available && !note.paused ? 'on' : 'off'),
          () => this.own.set('unknown'),
        );
      });
    });
    // The list of projects does not say whether one has it turned off.
    toObservable(computed(() => (this.own() === 'on' || this.own() === 'unknown' ? this.projectId() : null))).pipe(
      switchMap((id) => (id ? this.api.getProject(id) : of(null))),
      takeUntilDestroyed(inject(DestroyRef)),
    ).subscribe((project) => {
      if (project) this.closedProject.set(project.personal_memory_enabled === false ? project.id : null);
    });
  }
}
