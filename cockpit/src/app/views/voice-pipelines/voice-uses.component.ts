import {ChangeDetectionStrategy, Component, input} from '@angular/core';
import {RouterLink} from '@angular/router';
import {TranslocoPipe} from '@jsverse/transloco';
import {VoiceUse} from '../../core/models/voice.model';

/** What names a voice: automations and experts, each a link to where another one is chosen, and system defaults. */
@Component({
  selector: 'app-voice-uses',
  standalone: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [RouterLink, TranslocoPipe],
  template: `
    <ul>
      @for (use of uses(); track use.type + use.id) {
        <li>
          @switch (use.type) {
            @case ('automation') {
              <span class="type">{{ 'voicePipelines.uses.type.automation' | transloco }}</span>
              <a routerLink="/automations" [queryParams]="{automation: use.id}">{{ use.label }}</a>
            }
            @case ('expert') {
              <span class="type">{{ 'voicePipelines.uses.type.expert' | transloco }}</span>
              <a [routerLink]="['/experts', use.id]">{{ use.label }}</a>
            }
            @case ('default') {
              <span class="type">{{ 'voicePipelines.uses.type.default' | transloco }}</span>
              {{ defaultRows.includes(use.id) ? ('admin.providers.defaults.kind.' + use.id | transloco) : use.label }}
            }
            @default { <span class="type">{{ use.type }}</span> {{ use.label }} }
          }
        </li>
      }
    </ul>
  `,
  styles: [`
    ul { list-style: none; margin: 0; padding: 0; display: flex; flex-direction: column; gap: 0.35rem; }
    li { display: flex; flex-wrap: wrap; gap: 0 0.5rem; overflow-wrap: anywhere; }
    .type { color: var(--text-muted); }
    a { color: var(--accent-color); min-width: 0; }
  `],
})
export class VoiceUsesComponent {
  readonly uses = input.required<readonly VoiceUse[]>();
  /** Named as their rows in Admin → Defaults are. */
  protected readonly defaultRows: readonly string[] = ['live_voice', 'live_voice_fallback'];
}
