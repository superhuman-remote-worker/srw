import {ChangeDetectionStrategy, Component, input, model} from '@angular/core';
import {TranslocoPipe} from '@jsverse/transloco';
import {AppFormFieldComponent} from '../../../ui/form-field';
import {AppInputComponent} from '../../../ui/input';
import {AppCheckboxComponent} from '../../../ui/checkbox';
import {AppSelectComponent} from '../../../ui/select';

export interface EmbeddingSettings {
  dimensions?: number;
  recipe?: string;
  api?: 'content' | 'messages';
  min_score?: number | null;
}

@Component({
  selector: 'app-embedding-fields',
  standalone: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [TranslocoPipe, AppFormFieldComponent, AppInputComponent, AppCheckboxComponent, AppSelectComponent],
  template: `
    <app-form-field [label]="key + 'dimensions' | transloco" [forId]="prefix() + '-dimensions'"
      [hint]="key + 'dimensionsHint' | transloco">
      <app-input type="number" [inputId]="prefix() + '-dimensions'" min="1" max="4096" step="1"
        [value]="'' + (settings().dimensions ?? '')" [disabled]="disabled()"
        (valueChange)="change('dimensions', $event)" />
    </app-form-field>
    <app-form-field [label]="key + 'recipe' | transloco" [forId]="prefix() + '-recipe'">
      <app-select [inputId]="prefix() + '-recipe'" [value]="settings().recipe ?? ''"
        [disabled]="disabled()" (changed)="change('recipe', $event ?? '')">
        <option value="">{{ key + 'auto' | transloco }}</option>
        <option value="none">{{ key + 'none' | transloco }}</option>
        <option value="gemma">{{ key + 'gemma' | transloco }}</option>
        <option value="qwen3">{{ key + 'qwen' | transloco }}</option>
        <option value="qwen3-vl">{{ key + 'qwenVl' | transloco }}</option>
      </app-select>
    </app-form-field>
    <app-form-field [label]="key + 'form' | transloco" [forId]="prefix() + '-api'">
      <app-select [inputId]="prefix() + '-api'" [value]="settings().api ?? 'content'"
        [disabled]="disabled()" (changed)="change('api', $event)">
        <option value="content">{{ key + 'content' | transloco }}</option>
        <option value="messages">{{ key + 'messages' | transloco }}</option>
      </app-select>
    </app-form-field>
    @if (pictures()) {
      <app-form-field [label]="key + 'score' | transloco" [forId]="prefix() + '-score'"
        [hint]="key + 'scoreHint' | transloco">
        <app-input type="number" [inputId]="prefix() + '-score'" min="0" max="1" step="any"
          [placeholder]="key + 'auto' | transloco" [value]="'' + (settings().min_score ?? '')"
          [disabled]="disabled() || settings().min_score === null"
          (valueChange)="change('min_score', $event)" />
        <app-checkbox size="sm" [checked]="settings().min_score === null" [disabled]="disabled()"
          (changed)="change('min_score', $event ? null : '')">{{ key + 'all' | transloco }}</app-checkbox>
      </app-form-field>
    }
  `,
  styles: [`
    :host {
      display: grid;
      gap: 12px;
      grid-template-columns: repeat(auto-fit, minmax(min(100%, 14rem), 1fr));
      margin-bottom: 12px;
    }
    app-checkbox { margin-top: 6px; font-size: 0.8125rem; }
  `],
})
export class EmbeddingFieldsComponent {
  readonly key = 'admin.catalog.embedding.';
  readonly prefix = input.required<string>();
  readonly settings = model.required<EmbeddingSettings>();
  readonly pictures = input(false);
  readonly disabled = input(false);

  change(field: keyof EmbeddingSettings, value: string | null): void {
    const next = {...this.settings()};
    if (value === '') delete next[field];
    else if (field === 'api') next.api = value === 'messages' ? 'messages' : 'content';
    else if (field === 'recipe') next.recipe = value!;
    else if (field === 'min_score' && value === null) next.min_score = null;
    else next[field] = Number(value);
    this.settings.set(next);
  }
}
