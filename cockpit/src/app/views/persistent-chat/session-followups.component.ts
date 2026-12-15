import { Component, computed, effect, ElementRef, inject, output, signal, viewChild } from '@angular/core';
import { FormsModule } from '@angular/forms';
import { TranslocoPipe } from '@jsverse/transloco';
import { SessionSubmission } from '../../core/models/session-submission.model';
import { PersistentChatService } from '../../core/services/persistent-chat.service';
import { composeAgentContent, parseAttachmentHint } from '../../core/services/upload-stage';
import { AppButtonComponent } from '../../ui/button';
import { AppIconComponent } from '../../ui/icon';
import { AppIconButtonComponent } from '../../ui/icon-button';

@Component({
  selector: 'app-session-followups',
  standalone: true,
  imports: [FormsModule, TranslocoPipe, AppButtonComponent, AppIconButtonComponent, AppIconComponent],
  template: `
    @if (submissions.pending().length || editing() || submissions.error()) {
      <section data-testid="chat-followups" [attr.aria-label]="'chat.followUp.title' | transloco">
        @for (item of submissions.corrections(); track item.id) {
          <div class="row correction" data-testid="chat-submission" [attr.data-state]="item.state">
            <div class="copy">
              <strong role="status">{{ ('chat.followUp.' + item.state) | transloco }}</strong>
              <span>{{ item.content }}</span>
            </div>
            @if (item.state === 'held') {
              <app-icon-button size="md" variant="ghost" data-testid="chat-remove-submission"
                [ariaLabel]="'chat.composer.remove' | transloco" [tooltip]="'chat.composer.remove' | transloco"
                [disabled]="submissions.busy()" (clicked)="remove(item)"><app-icon size="sm">close</app-icon></app-icon-button>
            }
            @if (item.state === 'review' || item.state === 'uncertain') {
              <app-button variant="ghost" size="sm" (clicked)="reviewDraft.emit(item.content)">
                {{ 'chat.followUp.toDraft' | transloco }}
              </app-button>
              <app-button variant="ghost" size="sm" data-testid="chat-remove-submission"
                          [disabled]="submissions.busy()" (clicked)="remove(item)">
                {{ 'chat.queued.discard' | transloco }}
              </app-button>
            }
          </div>
        }
        @if (submissions.queued().length) {
          <div class="row heading">
            <strong role="status">{{ (submissions.paused() ? 'chat.followUp.paused' : 'chat.followUp.waiting')
                  | transloco:{count: submissions.queued().length} }}</strong>
            @if (submissions.paused() && !submissions.uncertain()) {
              <app-button variant="secondary" size="sm" data-testid="chat-resume-queue"
                          [disabled]="submissions.busy() || chat.isParked() || chat.isInterrupting()"
                          (clicked)="submissions.mutate({type: 'resume'})">
                {{ 'chat.followUp.resume' | transloco }}
              </app-button>
            }
          </div>
          @for (row of rows(); track row.item.id) {
            @let item = row.item;
            <div class="row" data-testid="chat-submission" [attr.data-state]="item.state">
              <span class="number">{{ $index + 1 }}</span>
              <div class="copy">
                @if (item.action === 'steer') {
                  <strong>{{ 'chat.followUp.promoted' | transloco }}</strong>
                }
                <span [title]="row.text">{{ row.text }}</span>
                @if (row.names.length) {
                  <span>{{ row.names.join(', ') }}</span>
                }
              </div>
              @if (item.state === 'starting') {
                <span role="status">{{ 'chat.followUp.starting' | transloco }}</span>
              } @else {
                <app-icon-button size="md" variant="ghost" data-testid="chat-edit-submission"
                  [ariaLabel]="'common.edit' | transloco" [tooltip]="'common.edit' | transloco"
                  [disabled]="submissions.busy() || !!editing()" (clicked)="edit(item)"><app-icon size="sm">edit</app-icon></app-icon-button>
                <app-icon-button size="md" variant="ghost" data-testid="chat-remove-submission"
                  [ariaLabel]="'chat.composer.remove' | transloco" [tooltip]="'chat.composer.remove' | transloco"
                  [disabled]="submissions.busy()" (clicked)="remove(item)"><app-icon size="sm">close</app-icon></app-icon-button>
              }
            </div>
          }
        }
        @if (editing(); as original) {
          <div class="row edit">
            <textarea #editor rows="2" data-testid="chat-edit-text" [attr.aria-label]="'common.edit' | transloco"
                      [(ngModel)]="editText" [disabled]="submissions.busy()"></textarea>
            @if (conflict()) {
              <span role="status">{{ 'chat.followUp.conflict' | transloco }}</span>
              <app-button variant="secondary" size="sm" (clicked)="reviewDraft.emit(editText)">
                {{ 'chat.followUp.toDraft' | transloco }}
              </app-button>
            } @else {
              <app-button variant="secondary" size="sm" data-testid="chat-save-submission"
                          [disabled]="submissions.busy() || !editText.trim()" (clicked)="save(original)">
                {{ 'common.save' | transloco }}
              </app-button>
            }
            <app-button variant="ghost" size="sm" [disabled]="submissions.busy()" (clicked)="editing.set(null)">
              {{ 'common.cancel' | transloco }}
            </app-button>
          </div>
        }
        @if (submissions.error(); as message) {
          <div class="row" role="alert">
            <span class="copy">{{ message | transloco }}</span>
            <app-button variant="ghost" size="sm" (clicked)="submissions.error.set(null)">
              {{ 'common.dismiss' | transloco }}
            </app-button>
          </div>
        }
      </section>
    }
  `,
  styles: `
    :host { display: block; }
    section {
      max-width: var(--chat-content-width);
      max-height: max(100px, 24dvh);
      overflow-y: auto;
      margin: 0 auto 6px;
      color: var(--text-secondary);
      font-size: 13px;
      scrollbar-width: thin;
      overscroll-behavior: contain;
    }
    .row {
      display: flex;
      align-items: center;
      gap: 6px;
      padding: 2px 6px;
      min-height: 30px;
      border-bottom: 1px solid var(--border-hairline);
    }
    strong { font-size: 12px; font-weight: 600; }
    .heading { justify-content: space-between; flex-wrap: wrap; }
    .copy { flex: 1; min-width: 0; overflow-wrap: anywhere; }
    .copy span {
      display: -webkit-box;
      -webkit-line-clamp: 2;
      -webkit-box-orient: vertical;
      overflow: hidden;
      color: var(--text-primary);
    }
    .correction, .edit { flex-wrap: wrap; }
    .correction .copy { flex-basis: 145px; }
    .number { width: 2ch; font-variant-numeric: tabular-nums; }
    textarea {
      flex: 1 1 220px;
      max-width: 100%;
      background: var(--panel-bg);
      border: 1px solid var(--border-color);
      border-radius: var(--radius-control);
      padding: 6px;
      color: var(--text-primary);
      font: inherit;
    }
    @media (max-width: 768px) {
      textarea { font-size: 16px; }
      .correction:has(app-button) .copy { flex-basis: 100%; }
      section:has(.correction[data-state="review"]) { max-height: clamp(110px, 34dvh, 260px); }
      .row { gap: 4px; padding-inline: 2px; }
    }
  `,
})
export class SessionFollowupsComponent {
  readonly chat = inject(PersistentChatService);
  readonly submissions = this.chat.submissions;
  readonly reviewDraft = output<string>();
  readonly rows = computed(() => this.submissions.queued().map(item => ({
    ...parseAttachmentHint(item.content), item,
  })));
  // Preserve the original version through a simultaneous pickup, edit or
  // removal. The losing edit never replaces the current composer draft.
  readonly editing = signal<SessionSubmission | null>(null);
  readonly editor = viewChild<ElementRef<HTMLTextAreaElement>>('editor');
  editText = '';
  readonly conflict = computed(() => {
    const original = this.editing();
    return !!original && !this.submissions.queued().some(item =>
      item.id === original.id && item.version === original.version);
  });

  constructor() {
    effect(() => this.editor()?.nativeElement.focus());
    effect(() => {
      this.chat.threadId();
      this.editing.set(null);
      this.editText = '';
    });
  }

  edit(item: SessionSubmission): void {
    this.editing.set(item);
    this.editText = parseAttachmentHint(item.content).text;
  }

  async save(item: SessionSubmission): Promise<void> {
    const {names, recordings} = parseAttachmentHint(item.content);
    const content = composeAgentContent(this.editText.trim(), names, recordings);
    if (await this.submissions.mutate({type: 'edit', item, content})) this.editing.set(null);
  }

  remove(item: SessionSubmission): void {
    void this.submissions.mutate({type: 'remove', item});
  }
}
