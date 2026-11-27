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

  it('starts oldest first with every row type shown', () => {
    const view = build();
    expect(view.order()).toBe('asc');
    expect([...view.hidden()]).toEqual([]);
  });

  it('keeps the view over a reload', () => {
    activeJobId.set('a');
    const view = build();
    view.toggleOrder();
    view.toggleKind('memory');
    const again = build();
    expect(again.order()).toBe('desc');
    expect([...again.hidden()]).toEqual(['memory']);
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
    view.showOnly('error');

    activeJobId.set('b');
    view.setOrder('asc');
    view.showAll();

    activeJobId.set('a');
    expect(view.order()).toBe('desc');
    expect([...view.hidden()]).toEqual(['llm', 'file', 'tool', 'cite', 'memory', 'system']);
    activeJobId.set('b');
    expect(view.order()).toBe('asc');
    expect([...view.hidden()]).toEqual([]);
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
    for (let i = 0; i < MAX_JOBS; i++) jobs[`job-${i}`] = {order: 'desc', hidden: [], at: i + 1};
    localStorage.setItem(
      TRACE_VIEW_STORAGE_KEY,
      JSON.stringify({last: {order: 'asc', hidden: []}, jobs}),
    );
    const seeded = build();
    activeJobId.set('newest');
    seeded.toggleKind('memory');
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
      JSON.stringify({
        last: {order: 'sideways', hidden: ['memory', 'no-such-type', 'memory'], filter: 'tools'},
        jobs: {a: null, b: {order: 'desc'}},
      }),
    );
    const view = build();
    expect(view.order()).toBe('asc');
    expect([...view.hidden()]).toEqual(['memory']);
    activeJobId.set('b');
    expect(view.order()).toBe('desc');
    expect([...view.hidden()]).toEqual([]);

    localStorage.setItem(TRACE_VIEW_STORAGE_KEY, 'not json');
    expect(build().order()).toBe('asc');
  });

  it('writes nothing when the view does not change', () => {
    const view = build();
    view.setOrder('asc');
    view.showAll();
    expect(localStorage.getItem(TRACE_VIEW_STORAGE_KEY)).toBeNull();
  });

  it('a chip hides its row type and shows it again', () => {
    const view = build();
    view.toggleKind('memory');
    view.toggleKind('file');
    // Kept in the chips' order, whatever order they were switched in.
    expect([...view.hidden()]).toEqual(['file', 'memory']);
    view.toggleKind('memory');
    expect([...view.hidden()]).toEqual(['file']);
  });

  it('"only this" hides every other type, and All shows them again', () => {
    const view = build();
    view.showOnly('error');
    expect(view.hidden().has('error')).toBe(false);
    expect(view.hidden().size).toBe(6);
    view.showAll();
    expect(view.hidden().size).toBe(0);
  });

  it('hands out the same set while the hidden types do not change', () => {
    // A panel's effect reads it; a new set for the same types would reload the list.
    activeJobId.set('a');
    const view = build();
    view.toggleKind('memory');
    const before = view.hidden();
    view.toggleOrder();
    expect(view.hidden()).toBe(before);
  });
});
