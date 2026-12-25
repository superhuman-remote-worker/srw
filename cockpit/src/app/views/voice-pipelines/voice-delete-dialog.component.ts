import {ChangeDetectionStrategy, Component, effect, inject, input, output, signal} from '@angular/core';
import {HttpErrorResponse} from '@angular/common/http';
import {TranslocoPipe, TranslocoService} from '@jsverse/transloco';
import {Observable, catchError, of, switchMap} from 'rxjs';
import {VoiceItem, VoiceUse} from '../../core/models/voice.model';
import {ApiService} from '../../core/services/api.service';
import {AppButtonComponent} from '../../ui/button';
import {AppDialogComponent} from '../../ui/dialog';
import {AppSpinnerComponent} from '../../ui/spinner';
import {VoiceUsesComponent} from './voice-uses.component';

/** What the list and the editor ask to delete. */
export interface VoiceToDelete {
  /** The voice's id as an expert, for what uses it. */
  id: string | null | undefined;
  /** Its stored resource. */
  uid: string;
  name: string;
}

/**
 * Deletes a voice, and says first what still speaks with it: a voice in use is
 * refused by the server, so the dialog offers its places instead of a button
 * that cannot work.
 */
@Component({
  selector: 'app-voice-delete-dialog',
  standalone: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [TranslocoPipe, AppButtonComponent, AppDialogComponent, AppSpinnerComponent, VoiceUsesComponent],
  template: `
    <app-dialog [open]="!!voice()" [title]="'voicePipelines.delete.title' | transloco" (closed)="closed.emit()">
      @if (voice(); as v) {
        @if (uses() === undefined) {
          <app-spinner />
        } @else if (uses()?.length) {
          <p>{{ 'voicePipelines.delete.inUse' | transloco: {name: v.name} }}</p>
          <app-voice-uses [uses]="uses()!" />
        } @else {
          <p>{{ 'voicePipelines.delete.body' | transloco: {name: v.name} }}</p>
        }
        @if (error()) { <p class="error" role="alert">{{ error() }}</p> }
      }
      <div appDialogActions>
        <app-button variant="secondary" (clicked)="closed.emit()">{{ (uses()?.length ? 'common.close' : 'common.cancel') | transloco }}</app-button>
        @if (!uses()?.length) {
          <app-button variant="danger" [loading]="deleting()" [disabled]="uses() === undefined" (clicked)="remove()">{{ 'common.delete' | transloco }}</app-button>
        }
      </div>
    </app-dialog>
  `,
  styles: [`
    p { margin: 0 0 0.75rem; overflow-wrap: anywhere; }
    .error { color: var(--danger); }
  `],
})
export class VoiceDeleteDialogComponent {
  private readonly api = inject(ApiService);
  private readonly transloco = inject(TranslocoService);

  readonly voice = input<VoiceToDelete | null>(null);
  readonly closed = output<void>();
  readonly deleted = output<void>();

  /** Undefined while they are read, null when the server does not say. */
  protected readonly uses = signal<VoiceUse[] | null | undefined>(undefined);
  protected readonly deleting = signal(false);
  protected readonly error = signal('');

  constructor() {
    effect((onCleanup) => {
      const voice = this.voice();
      this.uses.set(undefined);
      this.error.set('');
      if (!voice) return;
      const read = this.readUses(voice).subscribe((uses) => this.uses.set(uses));
      onCleanup(() => read.unsubscribe());
    });
  }

  protected remove(): void {
    const voice = this.voice();
    if (!voice || this.deleting()) return;
    this.deleting.set(true);
    this.error.set('');
    this.api.getResource<VoiceItem>(voice.uid)
      .pipe(switchMap((item) => this.api.deleteResource(voice.uid, item.resourceVersion)))
      .subscribe({
        next: () => {
          this.deleting.set(false);
          this.deleted.emit();
        },
        error: (error: HttpErrorResponse) => {
          this.deleting.set(false);
          const detail = error?.error?.detail;
          const reason: unknown = detail?.message ?? detail;
          this.error.set(typeof reason === 'string' ? reason : this.transloco.translate('voicePipelines.errors.deleteFailed'));
          // Somebody may have chosen it in the meantime.
          this.readUses(voice).subscribe((uses) => this.uses.set(uses));
        },
      });
  }

  private readUses(voice: VoiceToDelete): Observable<VoiceUse[] | null> {
    return voice.id ? this.api.getVoiceUses(voice.id).pipe(catchError(() => of(null))) : of(null);
  }
}
