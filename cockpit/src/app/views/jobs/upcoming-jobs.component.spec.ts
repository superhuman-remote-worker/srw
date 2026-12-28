import {HttpErrorResponse} from '@angular/common/http';
import {CUSTOM_ELEMENTS_SCHEMA, Pipe, PipeTransform, signal} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {TranslocoService} from '@jsverse/transloco';
import {of, throwError} from 'rxjs';
import {afterEach, beforeEach, describe, expect, it, vi} from 'vitest';
import {ScheduledJob} from '../../core/models/scheduled-job.model';
import {ErrorMessageService} from '../../core/services/error-message.service';
import {I18nService} from '../../core/services/i18n.service';
import {ScheduledJobsService} from '../../core/services/scheduled-jobs.service';
import {SettingsService} from '../../core/services/settings.service';
import {UserService} from '../../core/services/user.service';
import {AppToastService} from '../../ui/toast';
import {UpcomingJobsComponent} from './upcoming-jobs.component';
import {startTimeProblem} from './start-time-fields.component';

@Pipe({name: 'transloco', standalone: true})
class KeyPipe implements PipeTransform {
  transform(key: string): string {
    return key;
  }
}

const NOW = new Date('2027-01-14T09:05:00Z');

function row(id: string, more: Partial<ScheduledJob> = {}): ScheduledJob {
  return {
    id, user_id: 'me', user_name: 'Me', project_id: 'p1', project_name: 'Household',
    planned_by_thread_id: null, planned_by_job_id: null, job_id: null, state: 'planned',
    start_at: '2027-01-15T14:00:00+00:00', start_local: '2027-01-15T15:00:00', timezone: 'Europe/Berlin',
    next_try_at: '2027-01-15T14:00:00+00:00', status_text: null, description: `Task ${id}`,
    starting: false, delayed: false, ...more,
  };
}

function mount(rows: ScheduledJob[], more: Partial<Record<keyof ScheduledJobsService, unknown>> = {}) {
  const service = {
    upcoming: vi.fn(() => of([...rows])),
    change: vi.fn(() => of(row('a'))),
    cancel: vi.fn(() => of(row('a'))),
    ...more,
  };
  const toast = {danger: vi.fn()};
  TestBed.configureTestingModule({
    providers: [
      {provide: ScheduledJobsService, useValue: service},
      {provide: UserService, useValue: {currentUser: signal({id: 'me'})}},
      {provide: SettingsService, useValue: {timezone: signal('Europe/Berlin')}},
      {provide: I18nService, useValue: {activeLang: signal('en')}},
      {provide: ErrorMessageService, useValue: {translate: (e: HttpErrorResponse) => e.error.detail}},
      {provide: TranslocoService, useValue: {translate: (key: string) => key}},
      {provide: AppToastService, useValue: toast},
    ],
  });
  TestBed.overrideComponent(UpcomingJobsComponent, {set: {imports: [KeyPipe], schemas: [CUSTOM_ELEMENTS_SCHEMA]}});
  const fixture = TestBed.createComponent(UpcomingJobsComponent);
  const started = vi.fn();
  fixture.componentInstance.started.subscribe(started);
  fixture.detectChanges();
  return {fixture, component: fixture.componentInstance, service, toast, started, page: fixture.nativeElement as HTMLElement};
}

const refusal = (status: number, detail: unknown) => throwError(() => new HttpErrorResponse({status, error: {detail}}));

describe('Upcoming', () => {
  beforeEach(() => {
    vi.useFakeTimers();
    vi.setSystemTime(NOW);
  });
  afterEach(() => {
    TestBed.resetTestingModule();
    vi.useRealTimers();
  });

  it('says why a run of an officer waits, and whose it is', () => {
    const {page} = mount([
      row('a', {delayed: true, waits_for: 'in_line', status_text: 'x', officer: 'jarvis', description: null}),
      row('b', {delayed: true, waits_for: 'on_hold', status_text: 'x', officer: 'jarvis'}),
      row('c', {memory_name: 'Anna'}),
    ]);
    const [turn, hold, own] = [...page.querySelectorAll('[data-testid="upcoming-job"]')];
    // Its turn has not come: nothing is wrong. A hold is for somebody to lift.
    expect(turn.querySelector('.reason')).toBeNull();
    expect(turn.textContent).toContain('jobs.upcoming.waits.in_line');
    expect(turn.textContent).toContain('jobs.upcoming.whatIsDue');
    expect(turn.textContent).toContain('jobs.upcoming.ofOfficer');
    expect(hold.querySelector('.reason.waiting')?.textContent).toContain('jobs.upcoming.waits.on_hold');
    expect(hold.textContent).not.toContain('jobs.upcoming.delayed');
    expect(own.textContent).toContain('jobs.upcoming.withMemory');
  });

  it('moves a run without a text of its own', () => {
    const {component, service} = mount([row('a', {description: null})]);
    component.edit(component.rows()[0]);
    component.start.set({start_at: '2027-01-16T09:00', timezone: 'Europe/Berlin'});
    component.save();
    expect(service.change).toHaveBeenCalledWith('a', {start_at: '2027-01-16T09:00', timezone: 'Europe/Berlin'});
  });

  // "In three hours", from an agent or `srw run --in`: the server keeps no clock time.
  it('shows and edits one that was planned with a delay', () => {
    const {component, page, service} = mount([row('a', {start_local: null}), row('b')]);
    const [delay, clock] = [...page.querySelectorAll('.when strong')].map((when) => when.textContent);
    expect(delay).toBe('Friday, January 15, 2027 at 3:00 PM');
    expect(delay).toBe(clock);
    component.edit(component.rows()[0]);
    expect(component.start()).toEqual({start_at: '2027-01-15T15:00', timezone: 'Europe/Berlin'});
    component.task.set('Another task');
    component.save();
    expect(service.change).toHaveBeenCalledWith('a', {description: 'Another task'});
  });

  it('is not there when nothing is planned', () => {
    expect(mount([]).page.querySelector('section')).toBeNull();
  });

  it('says when, what, who and where it was planned', () => {
    const {page} = mount([row('a', {planned_by_thread_id: 't1'}), row('b', {user_id: 'x', timezone: 'Asia/Tokyo'})]);
    const [mine, theirs] = [...page.querySelectorAll('li')].map((li) => li.textContent!.replace(/\s+/g, ' '));
    expect(mine).toContain('Friday, January 15, 2027 at 3:00 PM');
    expect(mine).toContain('in 29 hours');
    expect(mine).toContain('Task a');
    expect(mine).toContain('jobs.upcoming.byYoujobs.upcoming.inSessionHousehold');
    expect(mine).not.toContain('Europe/Berlin');
    expect(theirs).toContain('jobs.upcoming.byHousehold');
    expect(theirs).toContain('Asia/Tokyo');
  });

  it('keeps one that did not start, with the reason', () => {
    const {page, service, component} = mount([row('a', {state: 'failed', status_text: 'The project is archived.'})]);
    expect(page.querySelector('.reason')!.textContent).toContain('The project is archived.');
    component.remove(component.rows()[0]);
    expect(service.cancel).toHaveBeenCalledWith('a');
    expect(component.rows()).toEqual([]);
  });

  it('shows three until asked for all', () => {
    const {component} = mount(['a', 'b', 'c', 'd'].map((id) => row(id)));
    expect(component.shown().length).toBe(3);
    component.all.set(true);
    expect(component.shown().length).toBe(4);
  });

  it('gives a viewer of the project no buttons', () => {
    const {component, page} = mount([row('a', {user_id: 'x'}), row('b')]);
    expect(page.querySelectorAll('.acts').length).toBe(2);
    // The JIT compiler of the specs does not know signal inputs.
    Object.assign(component, {roles: () => new Map([['p1', 'viewer']])});
    expect(component.rows().map((r) => component.mayChange(r))).toEqual([false, true]);
  });

  it('looks again soon while one is due, and says when it has become a job', () => {
    const rows = [row('a', {start_at: '2027-01-14T09:05:03+00:00'})];
    const {service, started} = mount(rows);
    rows.pop();
    vi.advanceTimersByTime(4_900);
    expect(service.upcoming).toHaveBeenCalledTimes(1);
    vi.advanceTimersByTime(200);
    expect(service.upcoming).toHaveBeenCalledTimes(2);
    expect(started).toHaveBeenCalledTimes(1);
    vi.advanceTimersByTime(20_000);
    expect(service.upcoming).toHaveBeenCalledTimes(2);
  });

  it('keeps what it shows when a look fails, and stops with the page', () => {
    const {component, service, fixture} = mount([row('a')]);
    service.upcoming.mockReturnValueOnce(refusal(502, 'x') as never);
    vi.advanceTimersByTime(30_000);
    expect(component.rows().length).toBe(1);
    fixture.destroy();
    vi.advanceTimersByTime(120_000);
    expect(service.upcoming).toHaveBeenCalledTimes(2);
  });

  describe('changing one', () => {
    it('sends only what changed', () => {
      const {component, service} = mount([row('a')]);
      component.edit(component.rows()[0]);
      component.task.set('Another task');
      component.save();
      expect(service.change).toHaveBeenLastCalledWith('a', {description: 'Another task'});
      component.edit(component.rows()[0]);
      component.start.set({start_at: '2027-01-16T08:00', timezone: 'Europe/Berlin'});
      component.save();
      expect(service.change).toHaveBeenLastCalledWith('a', {start_at: '2027-01-16T08:00', timezone: 'Europe/Berlin'});
      component.edit(component.rows()[0]);
      component.save();
      expect(service.change).toHaveBeenCalledTimes(2);
      expect(component.editing()).toBeNull();
    });

    it('plans one that failed again, on a new time', () => {
      const {component, service} = mount([row('a', {state: 'failed'})]);
      component.edit(component.rows()[0]);
      component.save();
      expect(service.change).toHaveBeenCalledWith('a', {start_at: '2027-01-14T12:00', timezone: 'Europe/Berlin'});
    });

    it('refuses a time that has passed before asking the server', () => {
      const {component, service} = mount([row('a')]);
      component.edit(component.rows()[0]);
      component.start.set({start_at: '2027-01-14T10:05', timezone: 'Europe/Berlin'});
      component.save();
      expect(service.change).not.toHaveBeenCalled();
      expect(component.problem()).toBe('jobs.startLater.past');
    });

    it('says that it is too late, and stays open', () => {
      const {component} = mount([row('a')], {
        change: () => refusal(409, {code: 'already_started', message: 'It has started as job 7.', job_id: '7'}),
      });
      component.edit(component.rows()[0]);
      component.task.set('x');
      component.save();
      expect(component.problem()).toBe('jobs.upcoming.refused.already_started');
      expect(component.editing()).not.toBeNull();
      expect(component.saving()).toBe(false);
    });
  });

  it('says why one could not be cancelled and looks again', () => {
    const {component, toast, service} = mount([row('a')], {cancel: () => refusal(403, 'Not yours')});
    component.remove(component.rows()[0]);
    expect(toast.danger).toHaveBeenCalledWith('Not yours');
    expect(service.upcoming).toHaveBeenCalledTimes(2);
  });
});

describe('startTimeProblem', () => {
  it('judges by the clock of the chosen zone', () => {
    expect(startTimeProblem({start_at: '2027-01-14T10:06', timezone: 'Europe/Berlin'}, NOW)).toBeNull();
    expect(startTimeProblem({start_at: '2027-01-14T10:06', timezone: 'Asia/Tokyo'}, NOW)).toBe('jobs.startLater.past');
    expect(startTimeProblem({start_at: 'T10:06', timezone: 'UTC'}, NOW)).toBe('jobs.startLater.incomplete');
    expect(startTimeProblem({start_at: '2027-01-15T', timezone: 'UTC'}, NOW)).toBe('jobs.startLater.incomplete');
  });
});
