import { Component, computed, inject, input, output } from '@angular/core';
import { TranslocoPipe } from '@jsverse/transloco';
import { SessionSubmission } from '../../core/models/session-submission.model';
import { PersistentChatService } from '../../core/services/persistent-chat.service';
import { parseAttachmentHint } from '../../core/services/upload-stage';
import { AppButtonComponent } from '../../ui/button';
import { AppIconComponent } from '../../ui/icon';
import { AppIconButtonComponent } from '../../ui/icon-button';

@Component({
  selector: 'app-session-followups',
  standalone: true,
  imports: [TranslocoPipe, AppButtonComponent, AppIconButtonComponent, AppIconComponent],
  template: `
    @if (submissions.pending().length || submissions.error()) {
      <section data-testid="chat-followups" [attr.aria-label]="'chat.followUp.title' | transloco">
        @for (item of submissions.corrections(); track item.id) {
          <div class="row correction" data-testid="chat-submission" [attr.data-state]="item.state" [class.editing]="editingId() === item.id">
            <div class="copy">
              <strong role="status">{{ ('chat.followUp.' + item.state) | transloco }}</strong>
              <span>{{ item.content }}</span>
            </div>
            @if (item.state === 'held') {
              <app-icon-button size="md" variant="ghost" data-testid="chat-edit-submission"
                [ariaLabel]="'common.edit' | transloco" [tooltip]="'common.edit' | transloco"
                [disabled]="submissions.busy() || editDisabled()" (clicked)="edit.emit(item)"><app-icon size="sm">edit</app-icon></app-icon-button>
              <app-icon-button size="md" variant="ghost" data-testid="chat-remove-submission"
                [ariaLabel]="'chat.composer.remove' | transloco" [tooltip]="'chat.composer.remove' | transloco"
                [disabled]="submissions.busy() || editingId() === item.id" (clicked)="remove(item)"><app-icon size="sm">close</app-icon></app-icon-button>
            }
            @if (item.state === 'review' || item.state === 'uncertain') {
              <app-button variant="ghost" size="sm" (clicked)="reviewDraft.emit(item.content)">
                {{ 'chat.followUp.toDraft' | transloco }}
              </app-button>
              <app-button variant="ghost" size="sm" data-testid="chat-remove-submission"
                          [disabled]="submissions.busy() || editingId() === item.id" (clicked)="remove(item)">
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
                          [disabled]="submissions.busy() || chat.isParked() || chat.isInterrupting() || asleep()"
                          [attr.title]="asleep() ? ('chat.followUp.resumeAsleep' | transloco) : null"
                          (clicked)="submissions.mutate({type: 'resume'})">
                {{ 'chat.followUp.resume' | transloco }}
              </app-button>
            }
          </div>
          @for (row of rows(); track row.item.id) {
            @let item = row.item;
            <div class="row" data-testid="chat-submission" [attr.data-state]="item.state" [class.editing]="editingId() === item.id">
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
                  [disabled]="submissions.busy() || editDisabled()" (clicked)="edit.emit(item)"><app-icon size="sm">edit</app-icon></app-icon-button>
                <app-icon-button size="md" variant="ghost" data-testid="chat-remove-submission"
                  [ariaLabel]="'chat.composer.remove' | transloco" [tooltip]="'chat.composer.remove' | transloco"
                  [disabled]="submissions.busy() || editingId() === item.id" (clicked)="remove(item)"><app-icon size="sm">close</app-icon></app-icon-button>
              }
            </div>
          }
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
    .correction { flex-wrap: wrap; }
    .correction .copy { flex-basis: 145px; }
    .editing { background: var(--surface-1); }
    .number { width: 2ch; font-variant-numeric: tabular-nums; }
    @media (max-width: 768px) {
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
  readonly edit = output<SessionSubmission>();
  readonly editDisabled = input(false);
  /** The server refuses to resume the queue of a sleeping session. */
  readonly asleep = computed(() => this.chat.threadStatus() === 'suspended');
  readonly editingId = input<string | undefined>();

  remove(item: SessionSubmission): void {
    void this.submissions.mutate({type: 'remove', item});
  }
}
