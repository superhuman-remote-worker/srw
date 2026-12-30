import type {WorkspaceContractProjection, WorkspaceLifecycleView} from '../models/api.model';

/** Only known, safe owner reasons are mapped to localized copy. */
export function workspaceLifecycleReasonKey(reason: string): string {
  if (reason === 'identity_unverified') return 'jobs.lifecycle.reason.identity';
  if (reason === 'resource_reservation_unavailable' || reason === 'resource_reservation_held') {
    return 'jobs.lifecycle.reason.capacity';
  }
  if (reason === 'active_workspace_access') return 'jobs.lifecycle.reason.access';
  if (reason === 'volume_missing') return 'jobs.lifecycle.reason.volumeMissing';
  if (reason === 'volume_replaced') return 'jobs.lifecycle.reason.volumeReplaced';
  if (reason === 'volume_unchecked') return 'jobs.lifecycle.reason.volumeUnchecked';
  if (reason === 'last_volume_busy') return 'jobs.lifecycle.reason.lastVolumeBusy';
  if (reason === 'last_pod_stopping') return 'jobs.lifecycle.reason.lastPodStopping';
  if (reason === 'restore_failed') return 'jobs.lifecycle.reason.restoreFailed';
  if (reason === 'snapshot_store_unavailable') return 'jobs.lifecycle.reason.storeUnavailable';
  if (reason === 'workspace_start_failed') return 'jobs.lifecycle.reason.startFailed';
  if (reason === 'cluster_refused') return 'jobs.lifecycle.reason.clusterRefused';
  if (reason === 'release_failed') return 'jobs.lifecycle.reason.releaseFailed';
  if (reason === 'store_unreachable') return 'jobs.lifecycle.reason.storeUnreachable';
  if (reason === 'start_timed_out') return 'jobs.lifecycle.reason.startTimedOut';
  if (reason === 'start_overdue') return 'jobs.lifecycle.reason.startOverdue';
  if (reason === 'disk_missing') return 'jobs.lifecycle.reason.diskMissing';
  if (reason === 'disk_unusable') return 'jobs.lifecycle.reason.diskUnusable';
  if (reason === 'disk_goes_with_vm') return 'jobs.lifecycle.reason.diskGoesWithVm';
  if (reason === 'execution_manifest_changed') return 'jobs.lifecycle.reason.settingsChanged';
  if (reason === 'job_admission_expired') return 'jobs.lifecycle.reason.timeLimitPassed';
  if (reason === 'snapshot_failed') return 'jobs.lifecycle.reason.snapshotFailed';
  if (reason === 'session_files_not_saved') return 'jobs.lifecycle.reason.sessionFilesNotSaved';
  if (reason === 'workspace_unreachable') return 'jobs.lifecycle.reason.workspaceUnreachable';
  if (reason === 'volume_being_deleted') return 'jobs.lifecycle.reason.volumeBeingDeleted';
  return 'jobs.lifecycle.reason.attention';
}

/** Whether the unsaved files of a finished job are kept; not while their volume is being deleted. */
export function unsavedFilesAreKept(lifecycle: WorkspaceLifecycleView): boolean {
  return lifecycle.state === 'unsaved' && lifecycle.reason_code !== 'volume_being_deleted';
}

/** Whether an ending session waits until its files are saved. Only Delete gives them up. */
export function sessionFilesNotSaved(lifecycle: WorkspaceLifecycleView | null | undefined): boolean {
  return lifecycle?.reason_code === 'session_files_not_saved';
}

/** Whether a resumed job waits until the storage of its last run is free. It then starts by itself. */
export function waitsForLastVolume(
  job: {workspace_lifecycle?: WorkspaceLifecycleView | null} | null | undefined,
): boolean {
  return job?.workspace_lifecycle?.reason_code === 'last_volume_busy';
}

/**
 * Whether the workspace waits for storage that is gone or was replaced:
 * nothing starts then, whatever the state says, until a person finds it.
 */
export function workspaceStorageLost(lifecycle: WorkspaceLifecycleView | null | undefined): boolean {
  return lifecycle?.reason_code === 'volume_missing' || lifecycle?.reason_code === 'volume_replaced';
}

/**
 * The question before a stateless End or Delete is forced
 * (`409 stateless_end_busy`) when no turn can run, because all that is busy is
 * a message that waits for lost storage; null for the usual question.
 */
export function waitingMessageQuestionKey(
  err: unknown,
  lifecycle: WorkspaceLifecycleView | null | undefined,
): string | null {
  if (!workspaceStorageLost(lifecycle)) return null;
  const detail = (err as {
    error?: {detail?: {code?: unknown; queue_state?: unknown; pending_input?: unknown}};
  } | null)?.error?.detail;
  if (
    detail?.code !== 'stateless_end_busy' ||
    detail.queue_state === 'leased' ||
    detail.pending_input !== true
  ) {
    return null;
  }
  return lifecycle?.reason_code === 'volume_replaced'
    ? 'sessions.confirmStorageReplaced'
    : 'sessions.confirmStorageGone';
}

/**
 * The API's own sentence for an End or a Delete that has not begun, because nobody
 * could say what is left of the session's VM (`503 vm_check_failed`); null for any
 * other answer. Nothing is shutting down then, and it says when to try again. The
 * code's text in the app is about a job, so ask this first.
 */
export function vmCheckFailedMessage(err: unknown): string | null {
  const detail = (err as {error?: {detail?: {code?: unknown; message?: unknown}}} | null)?.error?.detail;
  return detail?.code === 'vm_check_failed' && typeof detail.message === 'string' ? detail.message : null;
}

/**
 * When the workspace entered its state, as a date the date pipe can format;
 * null when the view has no time or one that is not a date (the pipe throws
 * on such a string).
 */
export function workspaceLifecycleSince(lifecycle: WorkspaceLifecycleView | null | undefined): Date | null {
  const since = lifecycle?.since;
  if (typeof since !== 'string' || !since) return null;
  const date = new Date(since);
  return Number.isNaN(date.getTime()) ? null : date;
}

/**
 * Whether the job runs in a VM: the tier its workspace contract assigns, as
 * the server decides it. Never the presence of `workspace_lifecycle`, which a
 * container job carries too.
 */
export function jobRunsInVm(
  job: {workspace_contract?: WorkspaceContractProjection | null} | null | undefined,
): boolean {
  return job?.workspace_contract?.assigned_backend === 'vm';
}
