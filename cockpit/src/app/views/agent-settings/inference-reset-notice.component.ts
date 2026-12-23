import {Component, EventEmitter, inject, Input, Output} from '@angular/core';
import {TranslocoPipe} from '@jsverse/transloco';
import {chatModelLabels, ModelService} from '../../core/services/model.service';
import {AppIconComponent} from '../../ui/icon';
import {InferenceReset} from './inference-reset';

/** "2 settings reset for <model> · Undo", under the control that changes the
 *  model. Nothing while there is nothing to say. */
@Component({
  selector: 'app-inference-reset-notice',
  standalone: true,
  imports: [TranslocoPipe, AppIconComponent],
  template: `
    <div role="status">
      @if (reset?.notice(); as notice) {
        <p class="inference-reset" data-testid="inference-reset">
          <app-icon size="xs">info</app-icon>
          <span>
            {{ (notice.count === 1 ? 'agentSettings.model.inferenceResetOne' : 'agentSettings.model.inferenceReset')
                | transloco: {n: notice.count, model: label(notice.model)} }}
            <button type="button" [disabled]="disabled" (click)="undo()">{{ 'agentSettings.model.inferenceResetUndo' | transloco }}</button>
          </span>
        </p>
      }
    </div>
  `,
  styles: [`
    .inference-reset {
      display: flex;
      align-items: flex-start;
      gap: 5px;
      margin: 5px 0 0;
      color: var(--text-muted);
      font-size: 12px;
      line-height: 1.5;
      overflow-wrap: anywhere;
    }
    app-icon {
      flex-shrink: 0;
      margin-top: 3px;
    }
    button {
      margin-left: 4px;
      padding: 0;
      border: none;
      background: none;
      color: var(--accent-color);
      font: inherit;
      text-decoration: underline;
      cursor: pointer;
    }
    button:disabled { opacity: 0.6; cursor: not-allowed; }
  `],
})
export class InferenceResetNoticeComponent {
  private readonly modelService = inject(ModelService);

  // Decorator inputs: the vitest JIT harness does not wire signal inputs.
  @Input() reset: InferenceReset | null = null;
  @Input() disabled = false;
  /** The values are back; the host sends or saves them. */
  @Output() readonly undone = new EventEmitter<void>();

  protected label(model: string): string {
    return chatModelLabels(this.modelService.models())[model] ?? model;
  }

  protected undo(): void {
    this.reset?.undo();
    this.undone.emit();
  }
}
