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
  if (reason === 'restore_failed') return 'jobs.lifecycle.reason.restoreFailed';
  if (reason === 'snapshot_store_unavailable') return 'jobs.lifecycle.reason.storeUnavailable';
  if (reason === 'workspace_start_failed') return 'jobs.lifecycle.reason.startFailed';
  if (reason === 'cluster_refused') return 'jobs.lifecycle.reason.clusterRefused';
  if (reason === 'release_failed') return 'jobs.lifecycle.reason.releaseFailed';
  if (reason === 'store_unreachable') return 'jobs.lifecycle.reason.storeUnreachable';
  if (reason === 'start_timed_out') return 'jobs.lifecycle.reason.startTimedOut';
  if (reason === 'start_overdue') return 'jobs.lifecycle.reason.startOverdue';
  if (reason === 'disk_missing') return 'jobs.lifecycle.reason.diskMissing';
  if (reason === 'disk_goes_with_vm') return 'jobs.lifecycle.reason.diskGoesWithVm';
  if (reason === 'execution_manifest_changed') return 'jobs.lifecycle.reason.settingsChanged';
  if (reason === 'job_admission_expired') return 'jobs.lifecycle.reason.timeLimitPassed';
  return 'jobs.lifecycle.reason.attention';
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
