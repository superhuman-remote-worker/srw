import {Component, computed, inject, OnInit, signal} from '@angular/core';
import {ActivatedRoute, Router} from '@angular/router';
import {TranslocoPipe, TranslocoService} from '@jsverse/transloco';
import {ApiService} from '../../core/services/api.service';
import type {SkillCreateRequest, SkillUpdateRequest} from '../../core/models/api.model';
import {AppButtonComponent} from '../../ui/button';
import {AppInputComponent} from '../../ui/input';
import {AppFormFieldComponent} from '../../ui/form-field';
import {AppIconComponent} from '../../ui/icon';
import {EditorHeaderComponent} from '../../shell/editor-header/editor-header.component';
import {SkillFilesEditorComponent} from './skill-files-editor.component';
import {
  filesToRecord,
  hasSkillMd,
  NEW_SKILL_TEMPLATE,
  recordToFiles,
  SkillFile,
} from './skill-editor.util';

@Component({
  selector: 'app-skill-editor',
  standalone: true,
  imports: [
    TranslocoPipe,
    AppButtonComponent,
    AppInputComponent,
    AppFormFieldComponent,
    AppIconComponent,
    EditorHeaderComponent,
    SkillFilesEditorComponent,
  ],
  template: `
    <!-- The same top edge as the expert and workspace editors: back to the
         list, the skill's name, the actions, and a save error where it stays
         in view. -->
    <app-editor-header [heading]="heading()" [backLabel]="'skills.title' | transloco" backLink="/skills">
      @if (isEdit()) {
        <span editorIcon class="title-icon" [style.color]="form.color" aria-hidden="true">
          <app-icon size="lg">{{ form.icon || 'extension' }}</app-icon>
        </span>
      }
      <div editorActions class="head-actions">
        <app-button variant="secondary" (clicked)="cancel()">
          {{ 'skills.cancel' | transloco }}
        </app-button>
        <app-button variant="primary" [disabled]="saving()" (clicked)="save()">
          {{ 'skills.save' | transloco }}
        </app-button>
      </div>
      @if (errorMessage()) {
        <div editorAlert class="banner err" role="alert">{{ errorMessage() }}</div>
      }
    </app-editor-header>

    <div class="editor">
      <section class="meta">
        <app-form-field [label]="'skills.displayName' | transloco">
          <app-input [value]="form.display_name" (valueChange)="form.display_name = $event" />
        </app-form-field>
        <app-form-field [label]="'skills.icon' | transloco">
          <app-input [value]="form.icon" (valueChange)="form.icon = $event" placeholder="extension" />
        </app-form-field>
        <app-form-field [label]="'skills.color' | transloco">
          <app-input [value]="form.color" (valueChange)="form.color = $event" placeholder="#6B7280" />
        </app-form-field>
        <app-form-field [label]="'skills.tags' | transloco">
          <app-input [value]="form.tags" (valueChange)="form.tags = $event" />
        </app-form-field>
      </section>

      <section class="files">
        <p class="hint">{{ 'skills.filesHint' | transloco }}</p>
        <app-skill-files-editor [files]="files()" (filesChange)="files.set($event)" />
      </section>
    </div>
  `,
  styles: [
    `
      :host {
        display: block;
        height: 100%;
        overflow-y: auto;
        /* Wider than the other editors: the body is a file. */
        --editor-width: 1100px;
      }
      .editor {
        padding: 1rem 1.5rem 3rem;
        max-width: var(--editor-width);
        margin: 0 auto;
      }
      .title-icon {
        display: inline-flex;
        flex-shrink: 0;
      }
      .head-actions {
        display: flex;
        gap: 0.5rem;
      }
      .meta {
        display: grid;
        grid-template-columns: 1fr 1fr;
        gap: 0.75rem 1rem;
        margin-bottom: 1.25rem;
        padding: 1.25rem;
        background: var(--panel-bg);
        border: 1px solid var(--border-hairline);
        border-radius: var(--radius-surface);
      }
      @media (max-width: 640px) {
        .editor {
          padding: 0.75rem 1rem 3rem;
        }
        .meta {
          grid-template-columns: 1fr;
          padding: 1rem;
        }
      }
      .hint {
        color: var(--text-muted);
        margin: 0 0 0.5rem;
      }
      .banner {
        padding: 0.5rem 0.75rem;
        border-radius: var(--radius-control);
        font-size: 0.875rem;
      }
      .banner.err {
        background: var(--danger-tint);
        color: var(--danger);
      }
    `,
  ],
})
export class SkillEditorComponent implements OnInit {
  private api = inject(ApiService);
  private router = inject(Router);
  private route = inject(ActivatedRoute);
  private transloco = inject(TranslocoService);

  editingId = signal<string | null>(null);
  saving = signal(false);
  errorMessage = signal('');
  files = signal<SkillFile[]>([{path: 'SKILL.md', content: NEW_SKILL_TEMPLATE}]);

  form = {display_name: '', icon: 'extension', color: '#6B7280', tags: ''};

  isEdit = computed(() => this.editingId() !== null);

  /** The page title: the skill's own name once it has one. */
  heading(): string {
    if (!this.isEdit()) return this.transloco.translate('skills.newTitle');
    return this.form.display_name.trim() || this.transloco.translate('skills.editTitle');
  }

  ngOnInit(): void {
    const id = this.route.snapshot.paramMap.get('id');
    if (!id) return;
    this.editingId.set(id);
    this.api.getSkillDetail(id).subscribe((d) => {
      if (!d) return;
      this.form.display_name = d.display_name ?? '';
      this.form.icon = d.icon ?? 'extension';
      this.form.color = d.color ?? '#6B7280';
      this.form.tags = (d.tags ?? []).join(', ');
      const arr = recordToFiles(d.files ?? {});
      this.files.set(arr.length ? arr : [{path: 'SKILL.md', content: NEW_SKILL_TEMPLATE}]);
    });
  }

  save(): void {
    this.errorMessage.set('');
    if (!hasSkillMd(this.files())) {
      this.errorMessage.set(this.transloco.translate('skills.needSkillMd'));
      return;
    }
    const tags = this.form.tags
      .split(',')
      .map((t) => t.trim())
      .filter(Boolean);
    const files = filesToRecord(this.files());
    this.saving.set(true);
    const id = this.editingId();
    const obs = id
      ? this.api.updateSkill(id, {
          files,
          display_name: this.form.display_name,
          icon: this.form.icon,
          color: this.form.color,
          tags,
        } as SkillUpdateRequest)
      : this.api.createSkill({
          files,
          display_name: this.form.display_name || null,
          icon: this.form.icon,
          color: this.form.color,
          tags,
        } as SkillCreateRequest);
    obs.subscribe({
      next: () => this.router.navigate(['/skills']),
      error: (err) => {
        this.saving.set(false);
        const d = (err as {error?: {detail?: unknown}})?.error?.detail;
        this.errorMessage.set(
          typeof d === 'string' ? d : this.transloco.translate('skills.saveFailed'),
        );
      },
    });
  }

  cancel(): void {
    this.router.navigate(['/skills']);
  }
}
