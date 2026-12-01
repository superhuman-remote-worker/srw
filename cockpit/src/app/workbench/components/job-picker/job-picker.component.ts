import {
  ChangeDetectionStrategy,
  Component,
  ElementRef,
  HostListener,
  computed,
  inject,
  input,
  output,
  signal,
  viewChild,
} from '@angular/core';
import { JobSummary } from '../../../core/models/audit.model';
import { jobDisplayName } from '../../../core/util/job-name';

/** Unique ids per instance, for `aria-controls` and `aria-activedescendant`. */
let nextPickerId = 0;

/** A job id as the server writes it. */
const JOB_ID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;

/**
 * The workbench's job selector: one control that shows the selected job, an
 * × that clears the selection, and a list to pick another job from.
 *
 * It is not a native `<select>`. An `<option>` holds only text and its popup
 * cannot be sized, so names were cut to 28 characters in code and the × had
 * no place. Here a name is shown whole and the layout shortens it: the
 * control and the list rows end in an ellipsis only when they are too narrow,
 * and `title` holds the full name and the job's id.
 *
 * The component holds no selection of its own. `jobs` is what the list shows,
 * `selectedId` what is selected, and `selectedJob` that job's row, which the
 * parent also passes when the job is not in `jobs` (a job opened by link that
 * is older than the list reaches).
 */
@Component({
  selector: 'app-job-picker',
  standalone: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
  template: `
    <div class="picker" [class.open]="open()" [class.has-job]="!!selectedId()">
      <button
        #trigger
        type="button"
        class="picker-trigger"
        aria-haspopup="listbox"
        [attr.aria-expanded]="open()"
        [attr.aria-controls]="listId"
        [attr.title]="triggerTitle()"
        (click)="toggle()"
        (keydown)="onTriggerKey($event)"
      >
        @if (selectedJob(); as job) {
          <span class="job-name">{{ nameOf(job) }}</span>
          <span class="job-meta">· {{ metaOf(job) }}</span>
        } @else if (selectedId()) {
          <span class="job-name job-id">{{ selectedId() }}</span>
          <span class="job-meta">· {{ unknown() ? 'not found' : 'loading' }}</span>
        } @else {
          <span class="placeholder">Select a job</span>
        }
      </button>
      @if (selectedId()) {
        <button
          type="button"
          class="picker-clear"
          aria-label="Clear the selected job"
          title="Clear the selected job"
          (click)="clear()"
        >
          ×
        </button>
      }
      <span class="picker-chevron" aria-hidden="true">▾</span>
    </div>

    @if (open()) {
      <div class="picker-popover" [style.left.px]="popoverLeft()">
        <input
          #filter
          type="text"
          class="picker-filter"
          role="combobox"
          aria-autocomplete="list"
          aria-expanded="true"
          aria-label="Filter the jobs"
          placeholder="Filter by name, status or ID, or paste a job ID"
          autocomplete="off"
          spellcheck="false"
          [attr.aria-controls]="listId"
          [attr.aria-activedescendant]="activeOptionId()"
          [value]="query()"
          (input)="onQuery($event)"
          (keydown)="onListKey($event)"
        />
        <ul class="picker-list" role="listbox" aria-label="Jobs" [attr.id]="listId">
          @for (job of shown(); track job.id; let i = $index) {
            <li
              role="option"
              class="picker-option"
              [class.active]="i === activeIndex()"
              [class.selected]="job.id === selectedId()"
              [attr.id]="optionId(i)"
              [attr.aria-selected]="job.id === selectedId()"
              [attr.data-job-id]="job.id"
              [attr.title]="titleOf(job)"
              (mouseenter)="activeIndex.set(i)"
              (mousedown)="onOptionPress($event, job.id)"
              (click)="choose(job)"
            >
              <span class="job-name" [class.job-id]="!hasName(job)">{{ nameOf(job) }}</span>
              <span class="job-status">{{ job.status }}</span>
              <span class="job-steps">
                @if (job.audit_count != null) {
                  {{ job.audit_count }} steps
                }
              </span>
            </li>
          } @empty {
            @if (typedId(); as id) {
              <!-- A whole job id that the list does not hold: the job can still be opened. -->
              <li
                role="option"
                class="picker-option active"
                aria-selected="false"
                [attr.id]="optionId(0)"
                [attr.data-job-id]="id"
                (mousedown)="onOptionPress($event, id)"
                (click)="pickId(id)"
              >
                <span class="job-name">Open job <span class="job-id">{{ id }}</span></span>
              </li>
            } @else {
              <li class="picker-empty">{{ jobs().length === 0 ? 'No jobs' : 'No job matches' }}</li>
            }
          }
        </ul>
      </div>
    }
  `,
  styles: [
    `
      :host {
        position: relative;
        display: block;
        min-width: 0;
      }

      /* One control: the job, the clear button and the chevron share a box. */
      .picker {
        display: flex;
        align-items: center;
        min-width: 0;
        border: 1px solid var(--border-color);
        border-radius: var(--radius-control);
        background: var(--panel-bg);
        color: var(--text-primary);
      }

      .picker:hover {
        border-color: var(--text-muted);
      }

      .picker.open,
      .picker:focus-within {
        border-color: var(--accent-color);
      }

      .picker-trigger {
        flex: 1;
        min-width: 0;
        display: flex;
        align-items: baseline;
        gap: 6px;
        overflow: hidden;
        padding: 6px 4px 6px 12px;
        border: none;
        background: transparent;
        color: inherit;
        font-size: 12px;
        font-family: 'JetBrains Mono', monospace;
        text-align: left;
        cursor: pointer;
      }

      .picker-trigger:focus {
        outline: none;
      }

      /* The layout shortens the name, nothing else does. In the control the
         name gives way first and the status after it, once the name is down
         to a few characters. */
      .job-name {
        flex: 0 1 auto;
        min-width: 0;
        overflow: hidden;
        white-space: nowrap;
        text-overflow: ellipsis;
      }

      .picker-trigger .job-name {
        flex-shrink: 1000;
        min-width: 3ch;
      }

      .job-meta,
      .placeholder {
        flex: 0 1 auto;
        min-width: 0;
        overflow: hidden;
        white-space: nowrap;
        text-overflow: ellipsis;
        color: var(--text-secondary);
      }

      .picker-clear {
        flex: none;
        width: 22px;
        height: 22px;
        padding: 0;
        border: none;
        border-radius: var(--radius-control);
        background: transparent;
        color: var(--text-secondary);
        font-size: 16px;
        line-height: 1;
        cursor: pointer;
      }

      .picker-clear:hover {
        background: var(--surface-0);
        color: var(--text-primary);
      }

      .picker-clear:focus-visible {
        outline: 2px solid var(--accent-color);
        outline-offset: 1px;
      }

      .picker-chevron {
        flex: none;
        padding: 0 10px 0 4px;
        color: var(--text-secondary);
        font-size: 11px;
        pointer-events: none;
      }

      /* The list opens under the control, at least as wide as it. */
      .picker-popover {
        position: absolute;
        top: calc(100% + 4px);
        left: 0;
        z-index: 1000;
        display: flex;
        flex-direction: column;
        width: max(100%, min(680px, 100vw - 32px));
        max-width: calc(100vw - 32px);
        max-height: min(70vh, 560px);
        border: 1px solid var(--border-color);
        border-radius: var(--radius-surface);
        background: var(--panel-bg);
        box-shadow: var(--shadow-md);
        overflow: hidden;
      }

      .picker-filter {
        flex: none;
        margin: 8px;
        padding: 6px 10px;
        border: 1px solid var(--border-color);
        border-radius: var(--radius-control);
        background: var(--surface-sunken);
        color: var(--text-primary);
        font-size: 12px;
        font-family: inherit;
      }

      .picker-filter::placeholder {
        color: var(--text-secondary);
      }

      .picker-filter:focus {
        outline: none;
        border-color: var(--accent-color);
      }

      .picker-list {
        flex: 1;
        min-height: 0;
        margin: 0;
        padding: 0 4px 4px;
        list-style: none;
        overflow-y: auto;
      }

      .picker-option {
        display: flex;
        align-items: baseline;
        gap: 12px;
        padding: 6px 8px;
        border-radius: var(--radius-control);
        color: var(--text-primary);
        font-size: 12px;
        cursor: pointer;
      }

      .picker-option .job-name {
        flex: 1 1 auto;
      }

      .picker-option.active {
        background: var(--surface-0);
      }

      /* The selected job: bold, with an accent bar. Not accent-coloured
         text, which is below 4.5:1 on the dark theme's panel. */
      .picker-option.selected {
        box-shadow: inset 3px 0 0 var(--accent-color);
      }

      .picker-option.selected .job-name {
        font-weight: 600;
      }

      .job-id {
        font-family: 'JetBrains Mono', monospace;
      }

      .job-status,
      .job-steps {
        flex: none;
        white-space: nowrap;
        color: var(--text-secondary);
        font-size: 11px;
        font-family: 'JetBrains Mono', monospace;
      }

      .job-steps {
        min-width: 76px;
        text-align: right;
      }

      .picker-empty {
        padding: 12px 8px;
        color: var(--text-secondary);
        font-size: 12px;
      }
    `,
  ],
})
export class JobPickerComponent {
  /** The jobs to pick from, in the order to list them. */
  readonly jobs = input<readonly JobSummary[]>([]);
  /** The selected job's id, or null. */
  readonly selectedId = input<string | null>(null);
  /** The selected job's row; null while it is not known (yet). */
  readonly selectedJob = input<JobSummary | null>(null);
  /** The server does not know the selected job, or the reader may not see it. */
  readonly unknown = input<boolean>(false);

  /** A job was picked. Emits its id. */
  readonly picked = output<string>();
  /** The × was pressed: no job is selected any more. */
  readonly cleared = output<void>();

  readonly open = signal(false);
  readonly query = signal('');
  /** The row the arrow keys are on. */
  readonly activeIndex = signal(0);
  /** How far the list is moved left so that it stays inside a narrow window. */
  protected readonly popoverLeft = signal(0);

  protected readonly listId = `job-picker-list-${nextPickerId++}`;

  private readonly host: HTMLElement = inject(ElementRef<HTMLElement>).nativeElement;
  private readonly trigger = viewChild<ElementRef<HTMLButtonElement>>('trigger');
  private readonly filter = viewChild<ElementRef<HTMLInputElement>>('filter');

  /** The jobs that match what was typed: every word in the name, status or id. */
  readonly shown = computed(() => {
    const words = this.query().toLowerCase().split(/\s+/).filter(Boolean);
    if (words.length === 0) return this.jobs();
    return this.jobs().filter((job) => {
      const text = `${jobDisplayName(job)} ${job.status} ${job.id}`.toLowerCase();
      return words.every((word) => text.includes(word));
    });
  });

  /**
   * What was typed, when it is a whole job id that no listed job has. The
   * list holds the newest jobs only; an older one is opened by its id.
   */
  readonly typedId = computed(() => {
    const typed = this.query().trim().toLowerCase();
    return JOB_ID.test(typed) && this.shown().length === 0 ? typed : null;
  });

  protected readonly activeOptionId = computed(() => {
    if (this.shown().length > 0) return this.optionId(this.activeIndex());
    return this.typedId() ? this.optionId(0) : null;
  });

  protected readonly triggerTitle = computed(() => {
    const job = this.selectedJob();
    if (job) return this.titleOf(job);
    return this.selectedId() ?? 'Select a job';
  });

  hasName(job: JobSummary): boolean {
    return jobDisplayName(job) !== '';
  }

  /** A job is called by its name, and by its id when it has none. */
  nameOf(job: JobSummary): string {
    return jobDisplayName(job) || job.id;
  }

  metaOf(job: JobSummary): string {
    return job.audit_count != null ? `${job.status} (${job.audit_count} steps)` : job.status;
  }

  /** The hover text: the whole name and the id. */
  titleOf(job: JobSummary): string {
    const name = jobDisplayName(job);
    return name ? `${name}\n${job.id}` : job.id;
  }

  optionId(index: number): string {
    return `${this.listId}-${index}`;
  }

  toggle(): void {
    if (this.open()) this.close();
    else this.show();
  }

  show(): void {
    if (this.open()) return;
    this.query.set('');
    const selected = this.jobs().findIndex((job) => job.id === this.selectedId());
    this.activeIndex.set(Math.max(0, selected));
    this.open.set(true);
    this.popoverLeft.set(0);
    // The popover renders after this turn.
    setTimeout(() => {
      this.keepPopoverInWindow();
      this.filter()?.nativeElement.focus();
      this.scrollActiveIntoView();
    });
  }

  close(refocus = true): void {
    if (!this.open()) return;
    this.open.set(false);
    if (refocus) this.trigger()?.nativeElement.focus();
  }

  choose(job: JobSummary): void {
    this.pickId(job.id);
  }

  pickId(jobId: string): void {
    this.close();
    if (jobId !== this.selectedId()) this.picked.emit(jobId);
  }

  /**
   * A row is picked when it is pressed, not when the press is released. The
   * list is refreshed while it is open (every 15 s, and when a typed id turns
   * out to be a listed job); a row that is drawn again between the press and
   * the release gets no click, and the pick was lost. `click` stays for a row
   * activated without a pointer.
   */
  onOptionPress(event: MouseEvent, jobId: string): void {
    event.preventDefault(); // the focus stays in the filter
    if (event.button === 0) this.pickId(jobId);
  }

  clear(): void {
    this.close(false);
    this.cleared.emit();
  }

  onQuery(event: Event): void {
    this.query.set((event.target as HTMLInputElement).value);
    this.activeIndex.set(0);
  }

  /** Arrow keys on the closed control open the list, as on a native select. */
  onTriggerKey(event: KeyboardEvent): void {
    if (event.key === 'ArrowDown' || event.key === 'ArrowUp') {
      event.preventDefault();
      this.show();
    }
  }

  onListKey(event: KeyboardEvent): void {
    const count = this.shown().length;
    switch (event.key) {
      case 'ArrowDown':
        event.preventDefault();
        if (count > 0) this.moveTo(Math.min(count - 1, this.activeIndex() + 1));
        break;
      case 'ArrowUp':
        event.preventDefault();
        if (count > 0) this.moveTo(Math.max(0, this.activeIndex() - 1));
        break;
      case 'Home':
        if (count > 0 && this.query() === '') {
          event.preventDefault();
          this.moveTo(0);
        }
        break;
      case 'End':
        if (count > 0 && this.query() === '') {
          event.preventDefault();
          this.moveTo(count - 1);
        }
        break;
      case 'Enter': {
        event.preventDefault();
        const job = this.shown()[this.activeIndex()];
        const typedId = this.typedId();
        if (job) this.choose(job);
        else if (typedId) this.pickId(typedId);
        break;
      }
      case 'Escape':
        event.preventDefault();
        event.stopPropagation();
        this.close();
        break;
      case 'Tab':
        this.close(false);
        break;
    }
  }

  /** A press anywhere else closes the list. */
  @HostListener('document:mousedown', ['$event'])
  onDocumentMouseDown(event: MouseEvent): void {
    if (this.open() && !this.host.contains(event.target as Node)) this.close(false);
  }

  /** The list is wider than the control; in a narrow window it would run out on the right. */
  private keepPopoverInWindow(): void {
    const popover = this.host.querySelector<HTMLElement>('.picker-popover');
    if (!popover) return;
    const left = this.host.getBoundingClientRect().left;
    const overflow = left + popover.offsetWidth - (window.innerWidth - 8);
    this.popoverLeft.set(overflow > 0 ? -Math.min(overflow, Math.max(0, left - 8)) : 0);
  }

  private moveTo(index: number): void {
    this.activeIndex.set(index);
    setTimeout(() => this.scrollActiveIntoView());
  }

  private scrollActiveIntoView(): void {
    const option = this.host.querySelector<HTMLElement>('.picker-option.active');
    option?.scrollIntoView?.({ block: 'nearest' });
  }
}
