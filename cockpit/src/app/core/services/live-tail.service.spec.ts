import {afterEach, beforeEach, describe, expect, it, vi} from 'vitest';
import {Signal, computed, signal} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {
  JOB_LIST_INTERVAL_MS,
  LiveTailService,
  LiveTailSource,
  TAIL_INTERVAL_MS,
} from './live-tail.service';
import {DataService} from './data.service';
import {JobContextService} from './job-context.service';
import {JobSummary} from '../models/audit.model';

function job(id: string, status: string): JobSummary {
  return {id, description: id, status, created_at: '2026-11-27T10:00:00Z', phases: null};
}

class FakeSource implements LiveTailSource {
  tails = 0;
  refreshes = 0;
  tail = vi.fn(async () => {
    this.tails++;
  });
  refresh = vi.fn(async () => {
    this.refreshes++;
  });
}

describe('LiveTailService', () => {
  let data: {
    currentJobId: ReturnType<typeof signal<string | null>>;
    autoRefreshEnabled: ReturnType<typeof signal<boolean>>;
    refreshRequests: ReturnType<typeof signal<number>>;
  };
  let jobs: {
    jobs: ReturnType<typeof signal<JobSummary[]>>;
    /** A job the list does not hold, read on its own (a job opened by link). */
    unlisted: ReturnType<typeof signal<JobSummary | null>>;
    activeJob: Signal<JobSummary | null>;
    refreshJobs: ReturnType<typeof vi.fn>;
  };
  let live: LiveTailService;

  /**
   * Let the service's effects see the signals that were just set, and let
   * the catch-up read it defers to the end of the turn run.
   */
  const settle = () => {
    TestBed.tick();
    vi.advanceTimersByTime(0);
  };

  beforeEach(() => {
    vi.useFakeTimers();
    data = {
      currentJobId: signal<string | null>(null),
      autoRefreshEnabled: signal(true),
      refreshRequests: signal(0),
    };
    const list = signal<JobSummary[]>([]);
    const unlisted = signal<JobSummary | null>(null);
    jobs = {
      jobs: list,
      unlisted,
      // As JobContextService: the selected job's row from the list, else its own read.
      activeJob: computed(() => {
        const id = data.currentJobId();
        return list().find((j) => j.id === id) ?? (unlisted()?.id === id ? unlisted() : null);
      }),
      refreshJobs: vi.fn(async () => undefined),
    };
    TestBed.configureTestingModule({
      providers: [
        LiveTailService,
        {provide: DataService, useValue: data},
        {provide: JobContextService, useValue: jobs},
      ],
    });
    live = TestBed.inject(LiveTailService);
  });

  afterEach(() => {
    vi.useRealTimers();
  });

  it('asks every open panel for its tail while the selected job runs', () => {
    const activity = new FakeSource();
    const chat = new FakeSource();
    live.attach(activity);
    live.attach(chat);
    jobs.jobs.set([job('a', 'processing')]);
    data.currentJobId.set('a');
    settle();
    expect(live.following()).toBe(true);
    expect(activity.tails).toBe(1); // catches up at once

    vi.advanceTimersByTime(TAIL_INTERVAL_MS * 3);
    expect(activity.tails).toBe(4);
    expect(chat.tails).toBe(4);
  });

  it('the catch-up read waits until the panels took the newly selected job', () => {
    // Asked in the same turn, a panel would still read for the job it
    // showed before: its own effect has not handed it the new one yet.
    const activity = new FakeSource();
    live.attach(activity);
    jobs.jobs.set([job('a', 'processing')]);
    data.currentJobId.set('a');
    TestBed.tick();
    expect(activity.tails).toBe(0);
    vi.advanceTimersByTime(0);
    expect(activity.tails).toBe(1);
  });

  it('never polls a job that is already finished when it is selected', () => {
    const activity = new FakeSource();
    live.attach(activity);
    jobs.jobs.set([job('a', 'completed')]);
    data.currentJobId.set('a');
    settle();
    vi.advanceTimersByTime(TAIL_INTERVAL_MS * 10);
    expect(live.following()).toBe(false);
    expect(activity.tails).toBe(0);
  });

  it('follows a running job the list does not hold (a job opened by link)', () => {
    // The picker lists the newest jobs only. The selected job's status then
    // comes from its own row, which JobContextService reads for it.
    const activity = new FakeSource();
    live.attach(activity);
    jobs.jobs.set([job('newer', 'completed')]);
    data.currentJobId.set('old');
    settle();
    expect(live.following()).toBe(false);

    jobs.unlisted.set(job('old', 'processing'));
    settle();
    expect(live.following()).toBe(true);
    expect(activity.tails).toBe(1);

    jobs.unlisted.set(job('old', 'completed'));
    settle();
    expect(live.following()).toBe(false);
    expect(activity.tails).toBe(2); // the read after the end
  });

  it('reads once more when the job ends, then stops', () => {
    const activity = new FakeSource();
    live.attach(activity);
    jobs.jobs.set([job('a', 'processing')]);
    data.currentJobId.set('a');
    settle();
    vi.advanceTimersByTime(TAIL_INTERVAL_MS);
    expect(activity.tails).toBe(2);

    jobs.jobs.set([job('a', 'completed')]); // the list refresh saw it end
    settle();
    expect(activity.tails).toBe(3); // the last rows
    vi.advanceTimersByTime(TAIL_INTERVAL_MS * 10);
    expect(activity.tails).toBe(3);
  });

  it('a job waiting for review or a dispatch is not polled, and is followed again when it runs', () => {
    const activity = new FakeSource();
    live.attach(activity);
    jobs.jobs.set([job('a', 'pending_review')]);
    data.currentJobId.set('a');
    settle();
    vi.advanceTimersByTime(TAIL_INTERVAL_MS * 3);
    expect(activity.tails).toBe(0);

    jobs.jobs.set([job('a', 'processing')]);
    settle();
    vi.advanceTimersByTime(TAIL_INTERVAL_MS);
    expect(activity.tails).toBe(2);
  });

  it('AUTO off: nothing is read, not even a last time', () => {
    const activity = new FakeSource();
    live.attach(activity);
    jobs.jobs.set([job('a', 'processing')]);
    data.currentJobId.set('a');
    settle();
    expect(activity.tails).toBe(1);

    data.autoRefreshEnabled.set(false);
    settle();
    vi.advanceTimersByTime(TAIL_INTERVAL_MS * 5);
    expect(activity.tails).toBe(1);

    data.autoRefreshEnabled.set(true); // back on: catch up at once
    settle();
    expect(activity.tails).toBe(2);
  });

  it('a closed panel is no longer asked', () => {
    const activity = new FakeSource();
    const detach = live.attach(activity);
    jobs.jobs.set([job('a', 'processing')]);
    data.currentJobId.set('a');
    settle();
    detach();
    detach(); // harmless twice
    settle();
    vi.advanceTimersByTime(TAIL_INTERVAL_MS * 3);
    expect(activity.tails).toBe(1);
    expect(live.following()).toBe(false);
  });

  it('two panels of one kind share their source until both are closed', () => {
    const activity = new FakeSource();
    const first = live.attach(activity);
    const second = live.attach(activity);
    jobs.jobs.set([job('a', 'processing')]);
    data.currentJobId.set('a');
    settle();
    expect(activity.tails).toBe(1); // one read for both
    first();
    settle();
    vi.advanceTimersByTime(TAIL_INTERVAL_MS);
    expect(activity.tails).toBe(2);
    second();
    settle();
    vi.advanceTimersByTime(TAIL_INTERVAL_MS * 3);
    expect(activity.tails).toBe(2);
  });

  it('switching from one running job to another follows the new one', () => {
    const activity = new FakeSource();
    live.attach(activity);
    jobs.jobs.set([job('a', 'processing'), job('b', 'processing')]);
    data.currentJobId.set('a');
    settle();
    data.currentJobId.set('b');
    settle();
    const before = activity.tails;
    jobs.jobs.set([job('a', 'completed'), job('b', 'processing')]); // the other one ended
    settle();
    expect(activity.tails).toBe(before);
    vi.advanceTimersByTime(TAIL_INTERVAL_MS);
    expect(activity.tails).toBe(before + 1);
  });

  it('a source that fails does not stop the others', async () => {
    const broken = new FakeSource();
    broken.tail.mockRejectedValue(new Error('boom'));
    const fine = new FakeSource();
    live.attach(broken);
    live.attach(fine);
    jobs.jobs.set([job('a', 'processing')]);
    data.currentJobId.set('a');
    settle();
    vi.advanceTimersByTime(TAIL_INTERVAL_MS);
    expect(fine.tails).toBe(2);
  });

  it("DataService.refresh() refreshes every open panel, also for a finished job and with AUTO off", () => {
    const activity = new FakeSource();
    const chat = new FakeSource();
    live.attach(activity);
    live.attach(chat);
    jobs.jobs.set([job('a', 'completed')]);
    data.currentJobId.set('a');
    data.autoRefreshEnabled.set(false);
    settle();
    expect(activity.refreshes).toBe(0);

    data.refreshRequests.update((n) => n + 1);
    settle();
    expect(activity.refreshes).toBe(1);
    expect(chat.refreshes).toBe(1);
    expect(activity.tails).toBe(0);
  });

  it('reads the job list every 15 s while a picker is on screen and AUTO is on', () => {
    const unwatch = live.watchJobList();
    settle();
    vi.advanceTimersByTime(JOB_LIST_INTERVAL_MS * 2);
    expect(jobs.refreshJobs).toHaveBeenCalledTimes(2);

    data.autoRefreshEnabled.set(false);
    settle();
    vi.advanceTimersByTime(JOB_LIST_INTERVAL_MS * 2);
    expect(jobs.refreshJobs).toHaveBeenCalledTimes(2);

    data.autoRefreshEnabled.set(true);
    settle();
    vi.advanceTimersByTime(JOB_LIST_INTERVAL_MS);
    expect(jobs.refreshJobs).toHaveBeenCalledTimes(3);

    unwatch(); // the workbench was left
    settle();
    vi.advanceTimersByTime(JOB_LIST_INTERVAL_MS * 2);
    expect(jobs.refreshJobs).toHaveBeenCalledTimes(3);
  });
});
