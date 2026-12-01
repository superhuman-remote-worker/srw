import { Injectable, computed, effect, inject, signal, untracked } from '@angular/core';
import { DataService } from './data.service';
import { JobContextService } from './job-context.service';

/**
 * What a workbench panel hands to {@link LiveTailService} so it follows the
 * selected job. AuditTraceService and ChatTraceService are the two lists; the
 * request viewer joins for `refresh()` only.
 */
export interface LiveTailSource {
  /**
   * Read what was written since the last read. Called every
   * {@link TAIL_INTERVAL_MS} while the job runs and AUTO is on; a source keeps
   * one request in flight and lets further calls join it.
   */
  tail(): Promise<void>;
  /** Bring the panel up to date now, whatever AUTO says. */
  refresh(): Promise<void>;
}

/** How often an open panel asks for the rows written since its last read. */
export const TAIL_INTERVAL_MS = 3000;

/** How often the job list (statuses, step counts) is read again. */
export const JOB_LIST_INTERVAL_MS = 15_000;

/**
 * Statuses in which a job writes rows. `paused` and `pending_review` wait for
 * a dispatch or a person; the job list (refreshed every 15 s while AUTO is on)
 * shows when such a job runs again, and the tail picks up from there.
 */
const WRITING_STATUSES: ReadonlySet<string> = new Set([
  'created',
  'pending',
  'processing',
  'waiting',
  'reviewing',
]);

/**
 * What the workbench's AUTO switch (`DataService.autoRefreshEnabled`) drives.
 *
 * **The panels follow a running job.** A panel calls {@link attach} with its
 * data source while it is on screen:
 *
 *     inject(DestroyRef).onDestroy(inject(LiveTailService).attach(this.trace));
 *
 * While AUTO is on and the selected job is in a writing status, every
 * attached source is asked for its tail every {@link TAIL_INTERVAL_MS}. When
 * the job leaves the writing statuses the sources are read once more, so the
 * job's last rows are there, and the timer stops. A job that is already
 * finished when it is selected is never polled.
 *
 * **The job list stays current.** While a view that shows the list is on
 * screen ({@link watchJobList}, the workbench's picker) and AUTO is on, the
 * list is read again every {@link JOB_LIST_INTERVAL_MS}, and with it the
 * selected job's own row when the list does not hold it. That is where the
 * selected job's status comes from, so the tail stops at most that long after
 * the job does.
 *
 * `DataService.refresh()` (the picker's refresh button) reaches the panels
 * through here as well: every attached source is refreshed, AUTO or not.
 */
@Injectable({ providedIn: 'root' })
export class LiveTailService {
  private readonly data = inject(DataService);
  private readonly jobContext = inject(JobContextService);

  /** Sources on screen, with how many panels show each. */
  private readonly sources = new Map<LiveTailSource, number>();
  private readonly sourceCount = signal(0);

  private timer: ReturnType<typeof setInterval> | null = null;
  private catchUp: ReturnType<typeof setTimeout> | null = null;
  /** The job the running timer follows. */
  private followedJobId: string | null = null;

  /** Views on screen that show the job list. */
  private readonly jobListWatchers = signal(0);
  private jobListTimer: ReturnType<typeof setInterval> | null = null;

  /**
   * The selected job is in a status in which it writes rows. Its row comes
   * from the job list, or from its own read when the list does not hold it
   * (`JobContextService.activeJob`), so a job opened by link is followed too.
   */
  readonly jobIsRunning = computed(() => {
    const job = this.jobContext.activeJob();
    return !!job && job.id === this.data.currentJobId() && WRITING_STATUSES.has(job.status);
  });

  /** The open panels are following the selected job right now. */
  readonly following = computed(
    () => this.data.autoRefreshEnabled() && this.sourceCount() > 0 && this.jobIsRunning(),
  );

  /** The job to follow right now, or null. The timer restarts only when this changes. */
  private readonly followTarget = computed(() =>
    this.following() ? this.data.currentJobId() : null,
  );

  constructor() {
    effect(() => {
      const target = this.followTarget();
      untracked(() => {
        const followed = this.followedJobId;
        this.stop();
        if (target) {
          this.start(target);
          return;
        }
        // The job stopped writing while it was followed: its last rows may
        // have landed after the previous read, so read once more. Not when
        // AUTO was switched off or the panels closed.
        if (
          followed &&
          followed === this.data.currentJobId() &&
          this.data.autoRefreshEnabled() &&
          this.sourceCount() > 0
        ) {
          void this.tailAll();
        }
      });
    });

    effect(() => {
      const refresh = this.data.autoRefreshEnabled() && this.jobListWatchers() > 0;
      untracked(() => {
        if (refresh && !this.jobListTimer) {
          this.jobListTimer = setInterval(() => void this.refreshJobList(), JOB_LIST_INTERVAL_MS);
        } else if (!refresh && this.jobListTimer) {
          clearInterval(this.jobListTimer);
          this.jobListTimer = null;
        }
      });
    });

    let handled = this.data.refreshRequests();
    effect(() => {
      const requests = this.data.refreshRequests();
      if (requests === handled) return;
      handled = requests;
      untracked(() => void this.refreshAll());
    });
  }

  /**
   * A panel's source joins the live tail for as long as the panel is on
   * screen. Returns the function that takes it out again.
   */
  attach(source: LiveTailSource): () => void {
    this.sources.set(source, (this.sources.get(source) ?? 0) + 1);
    this.sourceCount.set(this.sources.size);
    let attached = true;
    return () => {
      if (!attached) return;
      attached = false;
      const left = (this.sources.get(source) ?? 1) - 1;
      if (left > 0) this.sources.set(source, left);
      else this.sources.delete(source);
      this.sourceCount.set(this.sources.size);
    };
  }

  /**
   * A view that shows the job list is on screen: the list is read again every
   * {@link JOB_LIST_INTERVAL_MS} while AUTO is on. Returns the function to
   * call when the view goes.
   */
  watchJobList(): () => void {
    this.jobListWatchers.update((n) => n + 1);
    let watching = true;
    return () => {
      if (!watching) return;
      watching = false;
      this.jobListWatchers.update((n) => n - 1);
    };
  }

  /** Bring every open panel up to date now (the picker's refresh button). */
  refreshAll(): Promise<void> {
    return this.each((source) => source.refresh());
  }

  /**
   * One read at a time, and a failed read keeps the list on screen
   * (`JobContextService.refreshJobs`).
   */
  private async refreshJobList(): Promise<void> {
    try {
      await this.jobContext.refreshJobs();
    } catch (err) {
      console.warn('Job list refresh failed:', err);
    }
  }

  private tailAll(): Promise<void> {
    return this.each((source) => source.tail());
  }

  private async each(read: (source: LiveTailSource) => Promise<void>): Promise<void> {
    await Promise.all(
      [...this.sources.keys()].map((source) => read(source).catch(() => undefined)),
    );
  }

  private start(jobId: string): void {
    this.followedJobId = jobId;
    // Catch up at once: AUTO may have been off, or the tab asleep. "At once"
    // is after this turn, when the panels have taken the job that was just
    // selected; asked now, a panel would read for the job it showed before.
    this.catchUp = setTimeout(() => {
      this.catchUp = null;
      void this.tailAll();
    }, 0);
    this.timer = setInterval(() => void this.tailAll(), TAIL_INTERVAL_MS);
  }

  private stop(): void {
    if (this.timer) clearInterval(this.timer);
    if (this.catchUp) clearTimeout(this.catchUp);
    this.timer = null;
    this.catchUp = null;
    this.followedJobId = null;
  }
}
