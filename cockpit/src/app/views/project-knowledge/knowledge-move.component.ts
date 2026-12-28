import {ChangeDetectionStrategy, Component, DestroyRef, OnInit, inject, input, output, signal} from '@angular/core';
import {takeUntilDestroyed} from '@angular/core/rxjs-interop';
import {TranslocoPipe, TranslocoService} from '@jsverse/transloco';
import {finalize} from 'rxjs';
import {Note} from '../../core/models/knowledge.model';
import {KnowledgeService} from '../../core/services/knowledge.service';
import {AppButtonComponent} from '../../ui/button';
import {AppCheckboxComponent} from '../../ui/checkbox';
import {AppDialogComponent} from '../../ui/dialog';
import {AppInputComponent} from '../../ui/input';
import {AppToastService} from '../../ui/toast';
import {message} from './knowledge-error';

@Component({
  selector: 'app-knowledge-move',
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [TranslocoPipe, AppButtonComponent, AppCheckboxComponent, AppDialogComponent, AppInputComponent],
  styleUrl: './knowledge.scss',
  template: `
    <app-dialog [open]="true" [title]="'knowledge.move' | transloco" [closeLabel]="'knowledge.close' | transloco"
      [closable]="!busy()" [closeOnBackdrop]="!busy()" [closeOnEsc]="!busy()" (closed)="cancelled.emit()">
      <div class="stack">
        <div>
          <label for="kb-path">{{ 'knowledge.path' | transloco }}</label>
          <app-input inputId="kb-path" [(value)]="path" [disabled]="busy()" (keydown.enter)="move()" />
        </div>
        <app-checkbox [(checked)]="links" [disabled]="busy()">{{ 'knowledge.changeLinks' | transloco }}</app-checkbox>
        @if (error()) { <p class="error" role="alert">{{ error() }}</p> }
      </div>
      <app-button appDialogActions variant="secondary" [disabled]="busy()" (clicked)="cancelled.emit()">{{ 'knowledge.cancel' | transloco }}</app-button>
      <app-button appDialogActions [loading]="busy()" [disabled]="!path() || path() === note().path" (clicked)="move()">{{ 'knowledge.apply' | transloco }}</app-button>
    </app-dialog>
  `,
})
export class KnowledgeMoveComponent implements OnInit {
  private readonly api = inject(KnowledgeService);
  private readonly toast = inject(AppToastService);
  private readonly i18n = inject(TranslocoService);
  private readonly destroyRef = inject(DestroyRef);
  readonly note = input.required<Note>();
  readonly moved = output<Note>();
  readonly cancelled = output<void>();
  readonly path = signal('');
  readonly links = signal(true);
  readonly error = signal('');
  readonly busy = signal(false);

  ngOnInit() {
    this.path.set(this.note().path);
  }

  move() {
    const n = this.note();
    if (this.busy() || !this.path() || this.path() === n.path) return;
    this.busy.set(true);
    this.error.set('');
    this.api.save(n.kb_id, n.id, {path: this.path(), update_links: this.links()}).pipe(
      takeUntilDestroyed(this.destroyRef), finalize(() => this.busy.set(false))).subscribe({
      next: result => {
        if (result.deleted) {
          this.error.set(this.i18n.translate('knowledge.savedThenDeleted'));
          return;
        }
        const count = result.links_updated.filter(link => link.id !== null).length;
        this.toast.success(this.i18n.translate(count === 1 ? 'knowledge.movedOne' : 'knowledge.moved', {count}));
        this.moved.emit(result);
      },
      error: err => this.error.set(message(err, this.i18n)),
    });
  }
}
