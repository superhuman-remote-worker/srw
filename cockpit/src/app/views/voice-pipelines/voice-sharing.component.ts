import {ChangeDetectionStrategy, Component, inject, input, output, signal} from '@angular/core';
import {HttpErrorResponse} from '@angular/common/http';
import {TranslocoPipe, TranslocoService} from '@jsverse/transloco';
import {VoiceUse} from '../../core/models/voice.model';
import {ApiService} from '../../core/services/api.service';
import {AppSwitchComponent} from '../../ui/switch';
import {VoiceUsesComponent} from './voice-uses.component';

/** Lets everybody use a stored voice, or takes that back. It takes effect at once, not with Save. */
@Component({
  selector: 'app-voice-sharing',
  standalone: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [TranslocoPipe, AppSwitchComponent, VoiceUsesComponent],
  template: `
    <app-switch #switch [checked]="shared()" [disabled]="saving()" (changed)="share($event, switch)">{{ 'voicePipelines.sharing.label' | transloco }}</app-switch>
    <p>{{ 'voicePipelines.sharing.what' | transloco }}</p>
    @if (refused(); as refusal) {
      <p class="refused" role="alert">{{ refusal }}</p>
      @if (blockers().length) { <app-voice-uses [uses]="blockers()" /> }
    }
  `,
  styles: [`
    :host { display: flex; flex-direction: column; gap: 0.35rem; }
    p { margin: 0; color: var(--text-secondary); font-size: 0.8125rem; }
    .refused { padding: 0.5rem 0.75rem; border-radius: var(--radius-control); background: var(--danger-tint); color: var(--text-primary); font-size: 0.875rem; overflow-wrap: anywhere; }
  `],
})
export class VoiceSharingComponent {
  private readonly api = inject(ApiService);
  private readonly transloco = inject(TranslocoService);

  /** The voice's id as an expert. */
  readonly voice = input.required<string>();
  readonly shared = input(false);
  /** `version` of its stored resource, where the server says it. */
  readonly changed = output<{shared: boolean; version: number | null}>();

  protected readonly saving = signal(false);
  protected readonly refused = signal('');
  protected readonly blockers = signal<readonly VoiceUse[]>([]);

  protected share(shared: boolean, toggle: {checked: {set(v: boolean): void}}): void {
    this.saving.set(true);
    this.refused.set('');
    this.blockers.set([]);
    this.api.shareVoice(this.voice(), shared).subscribe({
      next: (version) => {
        this.saving.set(false);
        this.changed.emit({shared, version});
      },
      error: (error: unknown) => {
        this.saving.set(false);
        toggle.checked.set(!shared);
        const detail = error instanceof HttpErrorResponse ? error.error?.detail : null;
        const message = typeof detail === 'string' ? detail : detail?.message;
        this.refused.set(typeof message === 'string' ? message : this.transloco.translate('voicePipelines.sharing.failed'));
        if (Array.isArray(detail?.blockers)) this.blockers.set(detail.blockers);
      },
    });
  }
}
