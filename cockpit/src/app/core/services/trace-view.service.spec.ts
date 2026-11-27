import {beforeEach, describe, expect, it} from 'vitest';
import {signal} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {JobContextService} from './job-context.service';
import {MAX_JOBS, TRACE_VIEW_STORAGE_KEY, TraceViewService} from './trace-view.service';

describe('TraceViewService', () => {
  let activeJobId: ReturnType<typeof signal<string | null>>;

  /** A fresh service, as after a reload: what it knows comes from storage. */
  function build(): TraceViewService {
    TestBed.resetTestingModule();
    TestBed.configureTestingModule({
      providers: [TraceViewService, {provide: JobContextService, useValue: {activeJobId}}],
    });
    return TestBed.inject(TraceViewService);
  }

  beforeEach(() => {
    localStorage.removeItem(TRACE_VIEW_STORAGE_KEY);
    activeJobId = signal<string | null>(null);
  });

  it('starts oldest first with every row', () => {
    const view = build();
    expect(view.order()).toBe('asc');
    expect(view.filter()).toBe('all');
  });

  it('keeps the view over a reload', () => {
    activeJobId.set('a');
    const view = build();
    view.toggleOrder();
    view.setFilter('tools');
    const again = build();
    expect(again.order()).toBe('desc');
    expect(again.filter()).toBe('tools');
  });

  it('a job the reader has not changed the view on starts with the view set last', () => {
    // "Remembered per reader": newest first chosen on one job holds for the next.
    activeJobId.set('a');
    const view = build();
    view.setOrder('desc');
    activeJobId.set('b');
    expect(view.order()).toBe('desc');
  });

  it('a job keeps its own view when another job is changed', () => {
    activeJobId.set('a');
    const view = build();
    view.setOrder('desc');
    view.setFilter('errors');

    activeJobId.set('b');
    view.setOrder('asc');
    view.setFilter('all');

    activeJobId.set('a');
    expect(view.order()).toBe('desc');
    expect(view.filter()).toBe('errors');
    activeJobId.set('b');
    expect(view.order()).toBe('asc');
    expect(view.filter()).toBe('all');
    // A job never changed follows the last change, which was on b.
    activeJobId.set('c');
    expect(view.order()).toBe('asc');
  });

  it('a change with no job selected is the view to start jobs with', () => {
    const view = build();
    view.setOrder('desc');
    activeJobId.set('a');
    expect(view.order()).toBe('desc');
    expect(JSON.parse(localStorage.getItem(TRACE_VIEW_STORAGE_KEY)!).jobs).toEqual({});
  });

  it('keeps the views of the jobs changed last, and drops the oldest', () => {
    const view = build();
    const stored = () => JSON.parse(localStorage.getItem(TRACE_VIEW_STORAGE_KEY)!);
    // Seed MAX_JOBS jobs with rising times, then change one more.
    const jobs: Record<string, unknown> = {};
    for (let i = 0; i < MAX_JOBS; i++) jobs[`job-${i}`] = {order: 'desc', filter: 'all', at: i + 1};
    localStorage.setItem(
      TRACE_VIEW_STORAGE_KEY,
      JSON.stringify({last: {order: 'asc', filter: 'all'}, jobs}),
    );
    const seeded = build();
    activeJobId.set('newest');
    seeded.setFilter('tools');
    const ids = Object.keys(stored().jobs);
    expect(ids).toHaveLength(MAX_JOBS);
    expect(ids).toContain('newest');
    expect(ids).not.toContain('job-0');
    expect(ids).toContain('job-1');
    expect(view).toBeTruthy();
  });

  it('reads past anything in storage it does not know', () => {
    localStorage.setItem(
      TRACE_VIEW_STORAGE_KEY,
      JSON.stringify({last: {order: 'sideways', filter: 'everything'}, jobs: {a: null, b: {order: 'desc'}}}),
    );
    const view = build();
    expect(view.order()).toBe('asc');
    expect(view.filter()).toBe('all');
    activeJobId.set('b');
    expect(view.order()).toBe('desc');
    expect(view.filter()).toBe('all');

    localStorage.setItem(TRACE_VIEW_STORAGE_KEY, 'not json');
    expect(build().order()).toBe('asc');
  });

  it('writes nothing when the view does not change', () => {
    const view = build();
    view.setOrder('asc');
    view.setFilter('all');
    expect(localStorage.getItem(TRACE_VIEW_STORAGE_KEY)).toBeNull();
  });
});
