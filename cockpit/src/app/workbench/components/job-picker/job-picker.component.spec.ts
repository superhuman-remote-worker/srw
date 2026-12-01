import {afterEach, beforeEach, describe, expect, it, vi} from 'vitest';
import {WritableSignal, signal} from '@angular/core';
import {ComponentFixture, TestBed} from '@angular/core/testing';
import {JobPickerComponent} from './job-picker.component';
import {JobSummary} from '../../../core/models/audit.model';

function job(id: string, extra: Partial<JobSummary> = {}): JobSummary {
  return {
    id,
    description: `task of ${id}`,
    status: 'completed',
    created_at: '2026-11-27T10:00:00Z',
    phases: null,
    audit_count: 12,
    ...extra,
  };
}

const LONG_NAME =
  'Make a short presentation for our team about the new autumn menu at the Uferstube, five to seven slides, as a PDF';

describe('JobPickerComponent', () => {
  let fixture: ComponentFixture<JobPickerComponent>;
  let el: HTMLElement;
  let picked: string[];
  let cleared: number;

  const jobs = [
    job('aaaaaaaa-0000-4000-8000-000000000001', {title: 'Autumn menu deck', status: 'processing', audit_count: 30}),
    job('bbbbbbbb-0000-4000-8000-000000000002', {title: LONG_NAME}),
    job('cccccccc-0000-4000-8000-000000000003', {description: '', title: null, audit_count: null}),
  ];

  /**
   * Signal inputs cannot be bound in this pipeline (see
   * ui/expander/expander.component.spec.ts), so each is a signal put on the
   * instance before the first render; `inputs` holds them for later changes.
   * The same holds for the component's `viewChild` queries: where focus goes
   * is checked in a browser, not here.
   */
  let inputs: Record<string, WritableSignal<unknown>>;

  function mount(values: Record<string, unknown> = {}): void {
    fixture = TestBed.createComponent(JobPickerComponent);
    inputs = {};
    const all = {jobs, selectedId: null, selectedJob: null, unknown: false, ...values};
    for (const [name, value] of Object.entries(all)) {
      inputs[name] = signal(value);
      Object.defineProperty(fixture.componentInstance, name, {value: inputs[name]});
    }
    picked = [];
    cleared = 0;
    fixture.componentInstance.picked.subscribe((id) => picked.push(id));
    fixture.componentInstance.cleared.subscribe(() => cleared++);
    fixture.detectChanges();
    el = fixture.nativeElement;
  }

  const trigger = () => el.querySelector('.picker-trigger') as HTMLButtonElement;
  const options = () => [...el.querySelectorAll<HTMLElement>('.picker-option')];
  const filter = () => el.querySelector('.picker-filter') as HTMLInputElement;

  function open(): void {
    trigger().click();
    fixture.detectChanges();
    vi.runAllTimers();
  }

  function type(text: string): void {
    filter().value = text;
    filter().dispatchEvent(new Event('input'));
    fixture.detectChanges();
  }

  function key(name: string, target: HTMLElement = filter()): void {
    target.dispatchEvent(new KeyboardEvent('keydown', {key: name, bubbles: true}));
    fixture.detectChanges();
    vi.runAllTimers();
  }

  beforeEach(() => {
    vi.useFakeTimers();
    TestBed.configureTestingModule({imports: [JobPickerComponent]});
  });

  afterEach(() => {
    vi.useRealTimers();
  });

  it('shows no job and no × while nothing is selected', () => {
    mount();
    expect(trigger().textContent).toContain('Select a job');
    expect(el.querySelector('.picker-clear')).toBeNull();
    expect(el.querySelector('.picker-popover')).toBeNull();
  });

  it('shows the selected job by its whole name, with status and steps', () => {
    mount({selectedId: jobs[1].id, selectedJob: jobs[1]});
    const name = trigger().querySelector('.job-name') as HTMLElement;
    // The name is never cut in code: the layout shortens it, and the hover
    // text holds the whole name and the id.
    expect(name.textContent).toBe(LONG_NAME);
    expect(trigger().textContent).toContain('completed (12 steps)');
    expect(trigger().getAttribute('title')).toBe(`${LONG_NAME}\n${jobs[1].id}`);
  });

  it('shows a selected job that is not in the list (a job opened by link)', () => {
    const old = job('dddddddd-0000-4000-8000-000000000004', {title: 'An older job', status: 'processing'});
    mount({selectedId: old.id, selectedJob: old});
    expect(trigger().textContent).toContain('An older job');
    expect(trigger().textContent).toContain('processing');
  });

  it('shows the id while the selected job is not known, and says when it does not exist', () => {
    mount({selectedId: 'eeeeeeee-0000-4000-8000-000000000005'});
    expect(trigger().textContent).toContain('eeeeeeee-0000-4000-8000-000000000005');
    expect(trigger().textContent).toContain('loading');
    inputs['unknown'].set(true);
    fixture.detectChanges();
    expect(trigger().textContent).toContain('not found');
  });

  it('lists every job, an unnamed one by its id, and marks the selected one', () => {
    mount({selectedId: jobs[0].id, selectedJob: jobs[0]});
    open();
    expect(options().map((o) => o.querySelector('.job-name')!.textContent)).toEqual([
      'Autumn menu deck',
      LONG_NAME,
      jobs[2].id,
    ]);
    expect(options()[0].getAttribute('aria-selected')).toBe('true');
    expect(options()[1].getAttribute('aria-selected')).toBe('false');
    expect(options()[0].textContent).toContain('30 steps');
    expect(options()[2].getAttribute('title')).toBe(jobs[2].id);
    expect(trigger().getAttribute('aria-expanded')).toBe('true');
  });

  it('a click picks a job and closes the list', () => {
    mount();
    open();
    options()[1].click();
    fixture.detectChanges();
    expect(picked).toEqual([jobs[1].id]);
    expect(el.querySelector('.picker-popover')).toBeNull();
  });

  it('a press picks: a row redrawn before the release would get no click', () => {
    // The list refreshes while it is open. Chromium and Firefox both fire no
    // click on a row that was replaced between mousedown and mouseup.
    mount();
    open();
    const press = new MouseEvent('mousedown', {bubbles: true, cancelable: true, button: 0});
    options()[2].dispatchEvent(press);
    fixture.detectChanges();
    expect(picked).toEqual([jobs[2].id]);
    expect(press.defaultPrevented).toBe(true); // the focus stays in the filter
    expect(el.querySelector('.picker-popover')).toBeNull();
  });

  it('a press with another button does not pick', () => {
    mount();
    open();
    options()[1].dispatchEvent(new MouseEvent('mousedown', {bubbles: true, cancelable: true, button: 2}));
    fixture.detectChanges();
    expect(picked).toEqual([]);
    expect(el.querySelector('.picker-popover')).not.toBeNull();
  });

  it('picking the job that is already selected changes nothing', () => {
    mount({selectedId: jobs[0].id, selectedJob: jobs[0]});
    open();
    options()[0].click();
    expect(picked).toEqual([]);
  });

  it('the × clears the selection', () => {
    mount({selectedId: jobs[0].id, selectedJob: jobs[0]});
    (el.querySelector('.picker-clear') as HTMLButtonElement).click();
    expect(cleared).toBe(1);
    expect(picked).toEqual([]);
  });

  it('filters by name, status and id, every word', () => {
    mount();
    open();
    type('menu');
    expect(options()).toHaveLength(2);
    type('menu processing');
    expect(options().map((o) => o.getAttribute('data-job-id'))).toEqual([jobs[0].id]);
    type('cccccccc');
    expect(options().map((o) => o.getAttribute('data-job-id'))).toEqual([jobs[2].id]);
    type('no such job');
    expect(options()).toHaveLength(0);
    expect(el.querySelector('.picker-empty')!.textContent).toContain('No job matches');
  });

  it('a whole job id that is not in the list can be opened', () => {
    // The list holds the newest jobs only.
    const older = 'DDDDDDDD-0000-4000-8000-000000000004';
    mount();
    open();
    type('dddddddd-0000');
    expect(el.querySelector('.picker-empty')!.textContent).toContain('No job matches');
    type(` ${older} `);
    expect(options()).toHaveLength(1);
    expect(options()[0].textContent).toContain(`Open job ${older.toLowerCase()}`);
    key('Enter');
    expect(picked).toEqual([older.toLowerCase()]);
    expect(el.querySelector('.picker-popover')).toBeNull();
  });

  it('a typed id of a listed job filters to that job', () => {
    mount();
    open();
    type(jobs[1].id);
    expect(options().map((o) => o.getAttribute('data-job-id'))).toEqual([jobs[1].id]);
    expect(options()[0].textContent).not.toContain('Open job');
  });

  it('the keyboard opens the list, moves through it and picks', () => {
    mount();
    key('ArrowDown', trigger());
    expect(el.querySelector('.picker-popover')).not.toBeNull();
    expect(options()[0].classList.contains('active')).toBe(true);
    key('ArrowDown');
    key('ArrowDown');
    key('ArrowDown'); // stays on the last row
    expect(options()[2].classList.contains('active')).toBe(true);
    expect(filter().getAttribute('aria-activedescendant')).toBe(options()[2].id);
    key('ArrowUp');
    key('Enter');
    expect(picked).toEqual([jobs[1].id]);
    expect(el.querySelector('.picker-popover')).toBeNull();
  });

  it('opens on the selected job', () => {
    mount({selectedId: jobs[2].id, selectedJob: jobs[2]});
    open();
    expect(options()[2].classList.contains('active')).toBe(true);
  });

  it('Escape and a press outside close the list without picking', () => {
    mount();
    open();
    key('Escape');
    expect(el.querySelector('.picker-popover')).toBeNull();

    open();
    document.body.dispatchEvent(new MouseEvent('mousedown', {bubbles: true}));
    fixture.detectChanges();
    expect(el.querySelector('.picker-popover')).toBeNull();
    expect(picked).toEqual([]);
  });

  it('says so when there are no jobs', () => {
    mount({jobs: []});
    open();
    expect(el.querySelector('.picker-empty')!.textContent).toContain('No jobs');
  });
});
