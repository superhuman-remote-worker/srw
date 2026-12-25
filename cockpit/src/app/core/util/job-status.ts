import {BadgeTone} from '../../ui/badge/badge.component';
import type {WorkspaceCreationView, WorkspaceLifecycleView} from '../models/api.model';
import {waitsForLastVolume, workspaceLifecycleReasonKey} from './vm-lifecycle';
import {workspaceCreationMessageKey, workspaceCreationMessageParams} from './workspace-creation';

/**
 * Shared job-status vocabulary.
 *
 * `jobStatusTone` was copy-pasted verbatim into `job-list.component.ts` and
 * `job-review.component.ts`; the job tool card is the third consumer and the
 * point at which duplicating it again stops being defensible. Both call sites
 * now delegate here.
 *
 * `isTerminalJobStatus` is new — no terminal-status predicate existed anywhere
 * in the frontend, and a card that polls for live status needs one to know when
 * to stop. Getting it wrong is not cosmetic: too narrow and a finished job is
 * polled forever, too broad and the card freezes mid-run.
 *
 * Design: knowledge-base/knowledge/features/unified_tool_cards.md (slice 4).
 */

/**
 * Statuses from which a job never moves again on its own.
 *
 * `pending_review` is deliberately NOT terminal: the job stopped, but an
 * approval flips it to `completed`, and that transition is exactly what a
 * watching card must catch. (The same asymmetry drives the wake feature's
 * per-status dedup key — see knowledge-base/knowledge/features/session_wake_on_job_completion.md.)
 *
 * `paused` is also not terminal — the dispatcher re-picks a paused job.
 */
const TERMINAL_JOB_STATUSES: ReadonlySet<string> = new Set([
    'completed',
    'failed',
    'cancelled',
    'blocked_undelivered',
]);

export function isTerminalJobStatus(status: string | null | undefined): boolean {
    return !!status && TERMINAL_JOB_STATUSES.has(status);
}

/** True while a job is still doing work (as opposed to waiting on a human). */
export function isRunningJobStatus(status: string | null | undefined): boolean {
    return status === 'created' || status === 'processing' || status === 'waiting'
        || status === 'reviewing' || status === 'paused';
}

/**
 * Statuses from which a human can hand the job back with guidance.
 *
 * The rule is "stopped, and will not restart itself": the job is waiting on a
 * person, so replying to it is meaningful.
 *
 * Narrower than the server, deliberately. The server accepts stopped jobs but
 * refuses completed and blocked/undelivered outcomes. Several other statuses
 * would still be wrong to offer in a transcript card:
 *
 * - **`paused`** is dispatchable-and-unassigned — the dispatcher re-picks it on
 *   its own, and the card is already showing a spinner for it
 *   ({@link isRunningJobStatus}). A "continue" button under a spinner reads as
 *   broken.
 * - **`processing`/`created`/`waiting`/`reviewing`** are live; the job has not
 *   asked for anything.
 *
 * So: `pending_review` (the frozen-for-review case this exists for), plus
 * `failed` and `cancelled` (retry with guidance) — the same set the Jobs list
 * offers plain Resume on, minus `paused` ({@link canResumeFromJobsList}).
 */
export function canResumeJobStatus(status: string | null | undefined): boolean {
    return status === 'pending_review' || status === 'failed' || status === 'cancelled';
}

export interface JobOutcomeView {
    status?: string | null;
    completion_outcome_kind?: string | null;
    workspace_recovery?: {state?: string | null} | null;
    vm_creation?: {resumable?: boolean} | null;
}

/** Presentation status for a job whose storage status stays rolling-safe. */
export function effectiveJobStatus(job: JobOutcomeView | null | undefined): string {
    if (job?.workspace_recovery) {
        return job.workspace_recovery.state === 'paused_attention'
            ? 'recovery_paused'
            : 'recovering_workspace';
    }
    return job?.completion_outcome_kind === 'blocked_undelivered'
        ? 'blocked_undelivered'
        : (job?.status ?? '');
}

/** A blocked/undelivered terminal outcome is intentionally not resumable. */
export function canResumeJob(job: JobOutcomeView | null | undefined): boolean {
    if (job?.vm_creation) {
        return job.completion_outcome_kind !== 'blocked_undelivered'
            && !job.workspace_recovery
            && job.vm_creation.resumable === true
            && ['created', 'paused', 'failed'].includes(job.status ?? '');
    }
    return job?.completion_outcome_kind !== 'blocked_undelivered'
        && canResumeJobStatus(job?.status);
}

/**
 * Startup attention a Resume can repair: the workspace ran out of time, and
 * the server retires exactly that Pod and lets the dispatcher start a new one
 * on the same storage. Mirrors `RETIRABLE_STARTUP_ATTENTION_REASONS` in
 * `src/orchestrator/services/job_controls.py`; any other attention (a bad
 * image, a bad configuration) answers 409 to a Resume.
 */
const RETIRABLE_STARTUP_ATTENTION_REASONS: ReadonlySet<string> = new Set([
    'pull_deadline',
    'readiness_deadline',
    'ssh_deadline',
]);

/** What a paused job waits for. */
export type PausedWait =
    /** An agent that is free. */
    | 'agent'
    /** Its workspace, which starts by itself. */
    | 'workspace'
    /** The server, which goes on by itself and says in `error_message` what is in the way. */
    | 'server'
    /** A Resume; nothing goes on without one. */
    | 'resume'
    /** The answer to its request for a VM, in the inbox. */
    | 'decision'
    /** A job above it that is stopped; it goes on with that one. */
    | 'parent'
    /** Something a Resume does not change; the server refuses it. */
    | 'blocked';

export interface PausedJobView {
    error_message?: string | null;
    vm_creation?: {resumable?: boolean; state?: string} | null;
    workspace_creation?: Pick<WorkspaceCreationView, 'state' | 'reason_code' | 'automatic_retries_left'> | null;
    workspace_lifecycle?: WorkspaceLifecycleView | null;
    /** The single job has `freeze_data`, a row of the list only its type. */
    freeze_data?: unknown;
    freeze_type?: string | null;
    /** Who holds it, from its row or its progress: null when nobody does,
     *  undefined when that is not known. */
    held_by?: string | null;
    /** The stopped job above it that it waits for. */
    held_by_job_id?: string | null;
}

/** `held_by` of a job whose last report the server could not process. */
const REPORT_PARKED = 'completion_report_parked';
/** `held_by` of a job whose Resume the server refuses: its report is parked, or
 *  its worker was lost in the middle of a command. */
const REFUSES_RESUME: ReadonlySet<unknown> = new Set([REPORT_PARKED, 'worker_execution_outcome_unknown']);

/** Stops that `held_by` does not name, and that no sweeper of the server ends. */
const RESUME_FREEZES: ReadonlySet<unknown> = new Set(['project_archived', 'redispatch_livelock']);

/** Why the job is frozen. A row without the field is of an older server. */
function freezeType(job: Pick<PausedJobView, 'freeze_data' | 'freeze_type'>): unknown {
    return job.freeze_type === undefined ? asRecord(job.freeze_data)?.['freeze_type'] : job.freeze_type;
}

/** Whether the job waits until the last Pod of its workspace, which is asleep, has stopped. */
function waitsForLastPod(job: Pick<PausedJobView, 'workspace_lifecycle'>): boolean {
    return job.workspace_lifecycle?.state === 'suspended' && job.workspace_lifecycle.reason_code === 'last_pod_stopping';
}

/**
 * What a paused job waits for, and so whether a person has to do something.
 * The one place that decides it, for the Jobs list and the job's page.
 *
 * Where it is not known who holds the job, a Resume is offered, unless the job
 * itself says that it does nothing.
 *
 * What stops the job itself comes before a stopped parent: a Resume ends the
 * one, and the job then waits for the other.
 */
export function pausedWait(job: PausedJobView): PausedWait {
    if (REFUSES_RESUME.has(job.held_by)) return 'blocked';
    const freeze = freezeType(job);
    if (freeze === 'vm_upgrade_required') return 'decision';
    if (job.vm_creation) {
        // The server takes a Resume of an archived job here, also while its VM starts.
        if (job.vm_creation.resumable || freeze === 'project_archived') return 'resume';
        if (job.held_by || job.vm_creation.state === 'attention') return 'blocked';
        return job.held_by_job_id ? 'parent' : 'workspace';
    }
    const creation = job.workspace_creation;
    if (creation?.state === 'attention' && !creation.automatic_retries_left) {
        return RETIRABLE_STARTUP_ATTENTION_REASONS.has(creation.reason_code) ? 'resume' : 'blocked';
    }
    // A held start also where an administrator has to act first (`volume_replaced`):
    // only a Resume finds out that it is repaired.
    if (job.held_by || job.workspace_lifecycle?.state === 'wake_held' || RESUME_FREEZES.has(freeze)) return 'resume';
    if (job.held_by_job_id) return 'parent';
    if (waitsForLastVolume(job)) return 'workspace';
    if (job.held_by === undefined) return 'resume';
    if (creation || job.workspace_lifecycle?.state === 'waking' || waitsForLastPod(job)) return 'workspace';
    return job.error_message?.trim() ? 'server' : 'agent';
}

/** The label of a job's badge: what a paused one waits for when no Resume is
 *  asked for, else its status. Null for a status without a label. */
export function jobBadgeKey(job: JobsListResumeView | null | undefined): string | null {
    const status = effectiveJobStatus(job);
    switch (job && status === 'paused' ? pausedWait(job) : null) {
        case 'agent': return 'jobResult.queued';
        case 'workspace': return 'jobs.lifecycle.state.waking';
        case 'decision': return 'jobs.status.waiting_approval';
        default: return jobStatusLabelKey(status);
    }
}

/** What stops a paused job from outside of it. An older text of the server on
 *  the job is about something else then. */
export function heldCopy(job: JobsListResumeView | null | undefined): {key: string} | null {
    if (!job || effectiveJobStatus(job) !== 'paused') return null;
    if (job.held_by === REPORT_PARKED) return {key: 'jobs.detail.reportParked'};
    const wait = pausedWait(job);
    if (wait === 'resume' && freezeType(job) === 'project_archived') return {key: 'jobs.detail.projectArchived'};
    return wait === 'parent' ? {key: 'jobs.detail.parentStopped'} : null;
}

/** Why a job is paused, where the locale files have a text for it; else the server wrote one. */
export function pausedCopy(
    job: Omit<JobsListResumeView, 'workspace_creation'> & {workspace_creation?: WorkspaceCreationView | null},
): {key: string; params?: {exitCode?: number}} | null {
    const held = heldCopy(job);
    if (held) return held;
    const lifecycle = job.workspace_lifecycle;
    if (lifecycle?.reason_code && (lifecycle.state === 'wake_held' || lifecycle.state === 'waking'
        || (waitsForLastPod(job) && job.held_by === null))) {
        return {key: workspaceLifecycleReasonKey(lifecycle.reason_code)};
    }
    const creation = job.workspace_creation;
    return creation
        ? {key: workspaceCreationMessageKey(creation), params: workspaceCreationMessageParams(creation)}
        : null;
}

export interface JobsListResumeView extends Omit<JobOutcomeView, 'vm_creation'>, PausedJobView {}

/**
 * Whether the Jobs list and the job's page offer Resume: a job that stopped
 * (`failed`, `cancelled`), a `paused` one that waits for it
 * ({@link pausedWait}), a VM creation that asks for a retry, and a `created`
 * job whose workspace ran out of time starting.
 *
 * Any other `created` job is being started by the dispatcher: Resume there
 * did nothing useful. While its workspace was starting the server answered
 * 409, and before that it parked the job as `paused`
 * (knowledge-base/knowledge/issues/created_job_offers_resume_while_its_workspace_starts.md).
 * The caller still checks that the user may change the job.
 */
export function canResumeFromJobsList(job: JobsListResumeView | null | undefined): boolean {
    if (!job || job.workspace_recovery || job.completion_outcome_kind === 'blocked_undelivered') {
        return false;
    }
    const status = job.status ?? '';
    if (status === 'paused') return pausedWait(job) === 'resume';
    if (job.vm_creation) {
        return job.vm_creation.resumable === true
            && ['created', 'failed', 'cancelled'].includes(status);
    }
    if (status === 'created') {
        const creation = job.workspace_creation;
        return creation?.state === 'attention'
            && RETIRABLE_STARTUP_ATTENTION_REASONS.has(creation.reason_code);
    }
    return status === 'failed' || status === 'cancelled';
}

/**
 * Coerce a job's JSONB-backed field into an object.
 *
 * `GET /api/jobs/{id}` returns `context` and `freeze_data` as raw JSON
 * **strings**, not objects — asyncpg hands JSONB back as text and the
 * orchestrator passes it through. The cockpit `Job` model nonetheless types
 * them as `Record<string, any>`, so indexing straight into one type-checks,
 * compiles, and silently yields `undefined` forever. Verified against a real
 * dev job on 2026-07-29.
 *
 * Returns null for anything that isn't a usable object.
 */
export function asRecord(value: unknown): Record<string, unknown> | null {
    if (value && typeof value === 'object' && !Array.isArray(value)) {
        return value as Record<string, unknown>;
    }
    if (typeof value === 'string' && value.trim()) {
        try {
            const parsed: unknown = JSON.parse(value);
            if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) {
                return parsed as Record<string, unknown>;
            }
        } catch {
            return null;
        }
    }
    return null;
}

/**
 * Job statuses that have a `jobs.status.*` label in the locale files.
 *
 * Mirrors the `valid_status` CHECK constraint on `jobs`
 * (`0001_initial.sql:557`) — keep the two in step, and add the locale entry in
 * BOTH `en.json` and `de-DE.json` when the server gains a status, or the badge
 * silently degrades to the raw enum.
 *
 * Exists so the label can be resolved by the `transloco` pipe (which handles
 * catalogue loading and language switches) while still falling back to the raw
 * value for an unknown status. Resolving it with `TranslocoService.translate()`
 * inside a `computed()` looks simpler and is wrong: the call emits a transloco
 * event, and emitting during template evaluation trips NG0600.
 */
const LABELLED_JOB_STATUSES: ReadonlySet<string> = new Set([
    'created', 'processing', 'completed', 'failed', 'cancelled',
    'pending_review', 'paused', 'reviewing', 'waiting', 'waiting_for_reply',
    'blocked_undelivered',
    'recovering_workspace', 'recovery_paused',
]);

/** i18n key for a job status, or null when it has no label to fall back from. */
export function jobStatusLabelKey(status: string | null | undefined): string | null {
    return status && LABELLED_JOB_STATUSES.has(status) ? `jobs.status.${status}` : null;
}

/** Badge tone for a job status. Single source of truth for all three surfaces. */
export function jobStatusTone(status: string): BadgeTone {
    switch (status) {
        case 'completed':
            return 'success';
        case 'processing':
        case 'recovering_workspace':
        case 'pending_review':
        case 'waiting_for_reply':
        case 'blocked_undelivered':
            return 'warning';
        case 'failed':
        case 'recovery_paused':
            return 'danger';
        case 'created':
        case 'waiting':
            return 'info';
        case 'reviewing':
            return 'accent';
        case 'cancelled':
        case 'paused':
            return 'neutral';
        default:
            return 'neutral';
    }
}
