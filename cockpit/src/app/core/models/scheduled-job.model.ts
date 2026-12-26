/** A job planned to start once at a set time (`/api/scheduled-jobs`). */
export interface ScheduledJob {
  id: string;
  user_id: string | null;
  user_name?: string | null;
  project_id: string | null;
  project_name?: string | null;
  planned_by_thread_id: string | null;
  planned_by_job_id: string | null;
  /** The job it became, once started. */
  job_id: string | null;
  state: 'planned' | 'started' | 'failed' | 'cancelled';
  start_at: string;
  /** What the clock in `timezone` shows then, without an offset. */
  start_local: string;
  timezone: string;
  next_try_at: string;
  /** Why it could not start, or why it waits. */
  status_text: string | null;
  description: string | null;
  expert?: string | null;
  starting: boolean;
  delayed: boolean;
  /** When it will run, in words. In the answer to planning or changing it. */
  message?: string;
}

/** A clock time and its zone, as the person chose them. */
export interface StartTime {
  /** `2027-01-15T15:00` */
  start_at: string;
  timezone: string;
}
