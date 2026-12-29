import {ChangeDetectionStrategy, Component, inject, signal} from '@angular/core';
import {TranslocoPipe, TranslocoService} from '@jsverse/transloco';
import {PersonalMemoryNote, PersonalMemoryService} from '../../../core/services/personal-memory.service';
import {SidebarToggleComponent} from '../../../shell/sidebar-toggle/sidebar-toggle.component';
import {AppButtonComponent} from '../../../ui/button';
import {AppSwitchComponent} from '../../../ui/switch';
import {MemoryNoteComponent, memoryErrorText} from '../../memories/memory-note.component';
import {MEMORY_SECTION_STYLES} from '../../memories/memory-section.styles';

/**
 * Settings → Memory: the note the user's sessions keep about them
 * (personal memory). It lives in the user's personal vault as
 * memory/MEMORY.md. The text and its history are the shared
 * `app-memory-note`; this page adds what only a person's own note has: where
 * it lives and who reads it, the pause, and deleting it all.
 */
@Component({
  selector: 'app-memory-page',
  standalone: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [
    SidebarToggleComponent,
    TranslocoPipe,
    AppButtonComponent,
    AppSwitchComponent,
    MemoryNoteComponent,
  ],
  template: `
    <div class="memory-page">
      <div class="memory-container">
        <div class="page-header">
          <app-sidebar-toggle />
          <h1 class="page-title">{{ 'settings.memory.title' | transloco }}</h1>
        </div>

        <div class="page-desc">
          <p>
            {{ 'settings.memory.whereLives' | transloco }}
            @if (note()?.vault_url; as url) {
              <a [href]="url" target="_blank" rel="noopener">{{ 'settings.memory.openVault' | transloco }}</a>
            }
          </p>
          <p>{{ 'settings.memory.whoReads' | transloco }}</p>
          <p>{{ 'settings.memory.removing' | transloco }}</p>
        </div>

        <app-memory-note [source]="memory" [(note)]="note" [(error)]="error" [(busy)]="busy">
          @if (note(); as n) {
            <section class="memory-section pause-row">
              <app-switch
                [checked]="!n.paused"
                [disabled]="busy()"
                [ariaLabel]="'settings.memory.pauseLabel' | transloco"
                (changed)="setPaused(!$event)"
              />
              <div>
                <div class="row-title">{{ 'settings.memory.pauseLabel' | transloco }}</div>
                @if (n.paused) {
                  <div class="row-desc" data-testid="memory-paused">{{ 'settings.memory.paused' | transloco }}</div>
                }
              </div>
            </section>
          }
        </app-memory-note>

        @if (note(); as n) {
          @if (n.available) {
            <section class="memory-section danger">
              <h2 class="section-title">{{ 'settings.memory.deleteAllTitle' | transloco }}</h2>
              <p class="row-desc">{{ 'settings.memory.deleteAllDesc' | transloco }}</p>
              <app-button size="sm" variant="danger" [disabled]="busy() || !n.content.trim()" (clicked)="deleteAll()">
                {{ 'settings.memory.deleteAll' | transloco }}
              </app-button>
            </section>
          }
        }
      </div>
    </div>
  `,
  styles: [MEMORY_SECTION_STYLES, `
    /* overflow: auto matches the other settings pages: a short viewport must
       still scroll to the history and the delete section. */
    :host {
      display: block;
      height: 100%;
      overflow: auto;
    }

    .memory-page {
      padding: 24px;
      max-width: var(--content-max-width);
      margin: 0 auto;
    }

    .memory-container {
      display: flex;
      flex-direction: column;
      gap: 20px;
    }

    .page-header {
      display: flex;
      align-items: center;
      gap: 12px;
    }

    .page-title {
      margin: 0;
      font-size: 1.5rem;
    }

    .page-desc {
      color: var(--text-secondary);

      p {
        margin: 0 0 6px;
      }

      a {
        margin-left: 4px;
      }
    }

    .pause-row {
      display: flex;
      align-items: center;
      gap: 12px;
    }
  `],
})
export class MemoryPageComponent {
  readonly memory = inject(PersonalMemoryService);
  private readonly transloco = inject(TranslocoService);

  readonly note = signal<PersonalMemoryNote | null>(null);
  readonly error = signal<string | null>(null);
  readonly busy = signal(false);

  async setPaused(paused: boolean): Promise<void> {
    this.busy.set(true);
    try {
      const answer = await this.memory.pause(paused);
      const note = this.note();
      if (note) this.note.set({...note, paused: answer.paused});
    } catch (err) {
      this.error.set(memoryErrorText(err));
    } finally {
      this.busy.set(false);
    }
  }

  async deleteAll(): Promise<void> {
    if (!window.confirm(this.transloco.translate('settings.memory.deleteAllConfirm'))) return;
    this.busy.set(true);
    try {
      this.note.set(await this.memory.deleteAll());
      this.error.set(null);
    } catch (err) {
      this.error.set(memoryErrorText(err));
    } finally {
      this.busy.set(false);
    }
  }
}
