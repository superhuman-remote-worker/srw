import {
  ChangeDetectionStrategy,
  Component,
  OnDestroy,
  computed,
  input,
  output,
  signal,
} from '@angular/core';
import {TranslocoPipe} from '@jsverse/transloco';
import {AppIconComponent} from '../icon';
import {copyText} from '../copy-field/copy-text';

/** How long the "copied" check stays visible after a successful copy. */
const COPIED_RESET_MS = 2500;

/**
 * One identifier, shown the same way everywhere it appears.
 *
 * The value is always rendered whole. A short ID (a request number) therefore
 * never ends in an ellipsis. A long one (a job UUID) gives up characters only
 * when its container is too narrow for it: the layout shortens it, never a
 * fixed character count, so callers must not `slice()` the value or append
 * "..." themselves. The full value is in `title` in every case.
 *
 * `link` renders the value as a link that emits `opened`; `copyable` adds a
 * copy button. Both clicks stay inside the component, so the ID can sit in a
 * row that reacts to clicks itself.
 */
@Component({
  selector: 'app-id',
  standalone: true,
  imports: [TranslocoPipe, AppIconComponent],
  changeDetection: ChangeDetectionStrategy.OnPush,
  template: `
    @if (link()) {
      <button
        type="button"
        class="app-id__value app-id__value--link"
        [attr.title]="title()"
        (click)="open($event)"
      >{{ text() }}</button>
    } @else {
      <span class="app-id__value" [attr.title]="title()">{{ text() }}</span>
    }
    @if (copyable()) {
      <button
        type="button"
        class="app-id__copy"
        [class.app-id__copy--done]="copied()"
        [attr.aria-label]="(copied() ? 'common.copied' : 'common.copy') | transloco"
        [attr.title]="(copied() ? 'common.copied' : 'common.copy') | transloco"
        (click)="copy($event)"
      >
        <app-icon size="sm">{{ copied() ? 'check' : 'content_copy' }}</app-icon>
      </button>
    }
  `,
  styleUrl: './id.component.scss',
})
export class AppIdComponent implements OnDestroy {
  /** The full identifier. Never pre-shortened by the caller. */
  readonly value = input.required<string | number>();
  /** Show a copy button after the value. */
  readonly copyable = input<boolean>(false);
  /** Render the value as a link; a click emits `opened`. */
  readonly link = input<boolean>(false);
  /** Already-translated note added to the hover text, e.g. what the link opens. */
  readonly hint = input<string>('');

  /** The link was activated. Emits the full value. */
  readonly opened = output<string>();

  readonly copied = signal(false);

  protected readonly text = computed(() => String(this.value() ?? ''));
  protected readonly title = computed(() => {
    const hint = this.hint();
    return hint ? `${this.text()} · ${hint}` : this.text();
  });

  private resetTimer: ReturnType<typeof setTimeout> | null = null;

  open(event?: Event): void {
    event?.stopPropagation();
    this.opened.emit(this.text());
  }

  async copy(event?: Event): Promise<void> {
    event?.stopPropagation();
    if (!(await copyText(this.text()))) return;
    this.copied.set(true);
    if (this.resetTimer) clearTimeout(this.resetTimer);
    this.resetTimer = setTimeout(() => this.copied.set(false), COPIED_RESET_MS);
  }

  ngOnDestroy(): void {
    if (this.resetTimer) clearTimeout(this.resetTimer);
  }
}
