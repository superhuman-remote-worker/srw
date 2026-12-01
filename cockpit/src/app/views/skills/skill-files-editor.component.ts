import {
  Component,
  ElementRef,
  Injector,
  afterNextRender,
  computed,
  inject,
  input,
  model,
  signal,
} from '@angular/core';
import {TranslocoPipe} from '@jsverse/transloco';
import {AppButtonComponent} from '../../ui/button';
import {AppIconComponent} from '../../ui/icon';
import {AppInputComponent} from '../../ui/input';
import {AppTextareaComponent} from '../../ui/textarea';
import {SkillFile, skillFilePathError} from './skill-editor.util';

/**
 * A skill's files: one tab per file and the selected file's text.
 *
 * Used by the skill page and by the expert editor's "Written here" skills, so
 * both write a skill the same way. `SKILL.md` cannot be removed. A new file is
 * named in an input under the tabs (the page used to ask through
 * `window.prompt()`). The host owns the list through `files` (two-way); the
 * selected tab is this component's own state.
 */
@Component({
  selector: 'app-skill-files-editor',
  standalone: true,
  imports: [TranslocoPipe, AppButtonComponent, AppIconComponent, AppInputComponent, AppTextareaComponent],
  template: `
    <div class="file-tabs">
      @for (f of files(); track f.path; let i = $index) {
        <button
          type="button"
          class="file-tab"
          [class.active]="i === selectedIndex()"
          [attr.aria-pressed]="i === selectedIndex()"
          (click)="select(i)"
        >
          {{ f.path }}
        </button>
      }
      @if (!disabled() && !adding()) {
        <app-button class="add-file" variant="secondary" [size]="compact() ? 'sm' : 'md'" (clicked)="startAdd()">
          + {{ 'skills.addFile' | transloco }}
        </app-button>
      }
    </div>

    @if (adding()) {
      <div class="new-file">
        <app-input
          class="mono grow"
          size="sm"
          [value]="newPath()"
          [invalid]="!!pathError()"
          [ariaLabel]="'skills.newFilePath' | transloco"
          placeholder="references/guide.md"
          (valueChange)="newPath.set($event)"
          (keydown.enter)="confirmAdd($event)"
          (keydown.escape)="cancelAdd($event)"
        />
        <app-button variant="primary" size="sm" [disabled]="!canConfirm()" (clicked)="confirmAdd()">
          {{ 'skills.addFileConfirm' | transloco }}
        </app-button>
        <app-button variant="secondary" size="sm" (clicked)="cancelAdd()">
          {{ 'skills.cancel' | transloco }}
        </app-button>
      </div>
      @if (pathError(); as error) {
        <p class="path-error" role="alert">{{ error | transloco }}</p>
      }
    }

    <app-textarea
      class="mono"
      [value]="currentContent()"
      [rows]="rows()"
      [readonly]="disabled()"
      [ariaLabel]="currentPath()"
      (valueChange)="setContent($event)"
    />
    @if (canRemoveCurrent() && !disabled()) {
      <div class="file-remove">
        <app-button variant="danger" [size]="compact() ? 'sm' : 'md'" (clicked)="removeCurrent()">
          <app-icon size="sm">delete</app-icon>
          {{ 'skills.removeFile' | transloco }}
        </app-button>
      </div>
    }
  `,
  styles: [
    `
      :host {
        display: block;
      }
      .mono {
        font-family: var(--font-mono, monospace);
      }
      .file-tabs {
        display: flex;
        flex-wrap: wrap;
        gap: 0.25rem;
        align-items: center;
        margin-bottom: 0.5rem;
      }
      .file-tab {
        padding: 0.25rem 0.6rem;
        border: 1px solid var(--border-color);
        border-radius: var(--radius-control);
        background: var(--surface-2, transparent);
        color: var(--text-primary);
        cursor: pointer;
        font-family: var(--font-mono, monospace);
        font-size: 0.85rem;
      }
      .file-tab.active {
        border-color: var(--accent-color);
        background: color-mix(in srgb, var(--accent-color) 12%, transparent);
      }
      .file-tab:focus-visible {
        outline: 2px solid var(--accent-color);
        outline-offset: 2px;
      }
      .new-file {
        display: flex;
        flex-wrap: wrap;
        gap: 0.5rem;
        align-items: center;
        margin-bottom: 0.5rem;
      }
      .new-file .grow {
        flex: 1 1 220px;
      }
      .path-error {
        margin: -0.25rem 0 0.5rem;
        font-size: 0.8rem;
        color: var(--danger);
      }
      .file-remove {
        margin-top: 0.5rem;
      }
    `,
  ],
})
export class SkillFilesEditorComponent {
  private readonly host = inject(ElementRef<HTMLElement>);
  private readonly injector = inject(Injector);

  /** The skill's files, SKILL.md first. Two-way: every edit sets a new list. */
  readonly files = model<SkillFile[]>([]);
  readonly disabled = input(false);
  readonly rows = input(22);
  /** Smaller buttons, for a skill inside another form (the expert editor). */
  readonly compact = input(false);

  readonly selected = signal(0);
  /** The new-file input is showing. */
  readonly adding = signal(false);
  readonly newPath = signal('');

  /** The selected tab, kept in range when the list shrinks under it. */
  readonly selectedIndex = computed(() => {
    const n = this.files().length;
    const i = this.selected();
    return n === 0 ? 0 : Math.min(Math.max(i, 0), n - 1);
  });
  readonly currentContent = computed(() => this.files()[this.selectedIndex()]?.content ?? '');
  readonly currentPath = computed(() => this.files()[this.selectedIndex()]?.path ?? '');
  readonly canRemoveCurrent = computed(() => {
    const path = this.files()[this.selectedIndex()]?.path;
    return path !== undefined && path !== 'SKILL.md';
  });
  /** The i18n key saying why the typed path cannot be added; null if it can. */
  readonly pathError = computed(() => skillFilePathError(this.newPath(), this.files()));
  readonly canConfirm = computed(() => !!this.newPath() && !this.pathError());

  select(i: number): void {
    this.selected.set(i);
  }

  setContent(v: string): void {
    const i = this.selectedIndex();
    this.files.update((fs) => fs.map((f, idx) => (idx === i ? {...f, content: v} : f)));
  }

  startAdd(): void {
    this.newPath.set('');
    this.adding.set(true);
    afterNextRender(
      () => (this.host.nativeElement as HTMLElement).querySelector<HTMLInputElement>('.new-file input')?.focus(),
      {injector: this.injector},
    );
  }

  /** Add the typed path as an empty file and select it. Enter in the input
   *  confirms; it must not submit a surrounding form. */
  confirmAdd(event?: Event): void {
    event?.preventDefault();
    if (!this.canConfirm()) return;
    const path = this.newPath();
    this.files.update((fs) => [...fs, {path, content: ''}]);
    this.selected.set(this.files().length - 1);
    this.adding.set(false);
    this.newPath.set('');
  }

  cancelAdd(event?: Event): void {
    event?.preventDefault();
    this.adding.set(false);
    this.newPath.set('');
  }

  removeCurrent(): void {
    const i = this.selectedIndex();
    if (this.files()[i]?.path === 'SKILL.md') return;
    this.files.update((fs) => fs.filter((_, idx) => idx !== i));
    this.selected.set(0);
  }
}
