import {describe, expect, it} from 'vitest';
import {
  jobRunsInVm,
  waitingMessageQuestionKey,
  workspaceLifecycleReasonKey,
  workspaceLifecycleSince,
  workspaceStorageLost,
} from './vm-lifecycle';

describe('workspaceLifecycleReasonKey', () => {
  it('maps the reasons a container workspace is held for', () => {
    expect(workspaceLifecycleReasonKey('restore_failed')).toBe('jobs.lifecycle.reason.restoreFailed');
    expect(workspaceLifecycleReasonKey('snapshot_store_unavailable')).toBe('jobs.lifecycle.reason.storeUnavailable');
    expect(workspaceLifecycleReasonKey('workspace_start_failed')).toBe('jobs.lifecycle.reason.startFailed');
  });

  it('maps the reasons a container session\'s workspace is held or retried for', () => {
    expect(workspaceLifecycleReasonKey('volume_missing')).toBe('jobs.lifecycle.reason.volumeMissing');
    expect(workspaceLifecycleReasonKey('volume_replaced')).toBe('jobs.lifecycle.reason.volumeReplaced');
    expect(workspaceLifecycleReasonKey('cluster_refused')).toBe('jobs.lifecycle.reason.clusterRefused');
    expect(workspaceLifecycleReasonKey('release_failed')).toBe('jobs.lifecycle.reason.releaseFailed');
    expect(workspaceLifecycleReasonKey('store_unreachable')).toBe('jobs.lifecycle.reason.storeUnreachable');
    expect(workspaceLifecycleReasonKey('start_timed_out')).toBe('jobs.lifecycle.reason.startTimedOut');
    expect(workspaceLifecycleReasonKey('snapshot_failed')).toBe('jobs.lifecycle.reason.snapshotFailed');
    expect(workspaceLifecycleReasonKey('session_files_not_saved')).toBe('jobs.lifecycle.reason.sessionFilesNotSaved');
    expect(workspaceLifecycleReasonKey('workspace_unreachable')).toBe('jobs.lifecycle.reason.workspaceUnreachable');
    expect(workspaceLifecycleReasonKey('volume_being_deleted')).toBe('jobs.lifecycle.reason.volumeBeingDeleted');
    expect(workspaceLifecycleReasonKey('last_volume_busy')).toBe('jobs.lifecycle.reason.lastVolumeBusy');
    expect(workspaceLifecycleReasonKey('last_pod_stopping')).toBe('jobs.lifecycle.reason.lastPodStopping');
  });

  it('keeps the VM reasons', () => {
    expect(workspaceLifecycleReasonKey('identity_unverified')).toBe('jobs.lifecycle.reason.identity');
    expect(workspaceLifecycleReasonKey('resource_reservation_unavailable')).toBe('jobs.lifecycle.reason.capacity');
    expect(workspaceLifecycleReasonKey('resource_reservation_held')).toBe('jobs.lifecycle.reason.capacity');
    expect(workspaceLifecycleReasonKey('active_workspace_access')).toBe('jobs.lifecycle.reason.access');
    expect(workspaceLifecycleReasonKey('disk_goes_with_vm')).toBe('jobs.lifecycle.reason.diskGoesWithVm');
    expect(workspaceLifecycleReasonKey('volume_unchecked')).toBe('jobs.lifecycle.reason.volumeUnchecked');
  });

  it('maps the reasons a VM cannot start for', () => {
    expect(workspaceLifecycleReasonKey('disk_missing')).toBe('jobs.lifecycle.reason.diskMissing');
    expect(workspaceLifecycleReasonKey('disk_unusable')).toBe('jobs.lifecycle.reason.diskUnusable');
    expect(workspaceLifecycleReasonKey('execution_manifest_changed')).toBe('jobs.lifecycle.reason.settingsChanged');
    expect(workspaceLifecycleReasonKey('job_admission_expired')).toBe('jobs.lifecycle.reason.timeLimitPassed');
    expect(workspaceLifecycleReasonKey('start_overdue')).toBe('jobs.lifecycle.reason.startOverdue');
  });

  it('maps an unknown reason to the generic text, never to its code', () => {
    expect(workspaceLifecycleReasonKey('something_new')).toBe('jobs.lifecycle.reason.attention');
    expect(workspaceLifecycleReasonKey('')).toBe('jobs.lifecycle.reason.attention');
  });
});

describe('workspaceLifecycleSince', () => {
  it('reads a server time', () => {
    expect(workspaceLifecycleSince({state: 'suspended', since: '2026-12-01T10:00:00Z'})?.toISOString())
      .toBe('2026-12-01T10:00:00.000Z');
  });

  it('has no time when the view has none or one that is not a date', () => {
    expect(workspaceLifecycleSince({state: 'waking'})).toBeNull();
    expect(workspaceLifecycleSince({state: 'suspended', since: null})).toBeNull();
    expect(workspaceLifecycleSince({state: 'suspended', since: ''})).toBeNull();
    expect(workspaceLifecycleSince({state: 'suspended', since: 'yesterday'})).toBeNull();
    expect(workspaceLifecycleSince({state: 'suspended', since: 42 as unknown as string})).toBeNull();
    expect(workspaceLifecycleSince(null)).toBeNull();
    expect(workspaceLifecycleSince(undefined)).toBeNull();
  });
});

describe('workspaceStorageLost', () => {
  it('knows the two reasons that no start follows', () => {
    expect(workspaceStorageLost({state: 'waking', reason_code: 'volume_missing'})).toBe(true);
    expect(workspaceStorageLost({state: 'waking', reason_code: 'volume_replaced'})).toBe(true);
    expect(workspaceStorageLost({state: 'waking', reason_code: 'cluster_refused'})).toBe(false);
    expect(workspaceStorageLost({state: 'waking'})).toBe(false);
    expect(workspaceStorageLost(null)).toBe(false);
    expect(workspaceStorageLost(undefined)).toBe(false);
  });
});

describe('waitingMessageQuestionKey', () => {
  const busy = (detail: Record<string, unknown>) =>
    ({status: 409, error: {detail: {code: 'stateless_end_busy', queue_state: 'queued', pending_input: true, ...detail}}});
  const gone = {state: 'waking', reason_code: 'volume_missing'};

  it('names the storage when only a message waits for it', () => {
    expect(waitingMessageQuestionKey(busy({}), gone)).toBe('sessions.confirmStorageGone');
    expect(waitingMessageQuestionKey(busy({}), {state: 'waking', reason_code: 'volume_replaced'}))
      .toBe('sessions.confirmStorageReplaced');
  });

  it('leaves the usual question when a turn may run or the storage is there', () => {
    // The list can be older than the refusal: the claim is back and a turn runs.
    expect(waitingMessageQuestionKey(busy({queue_state: 'leased'}), gone)).toBeNull();
    expect(waitingMessageQuestionKey(busy({pending_input: false, pending_control: true}), gone)).toBeNull();
    expect(waitingMessageQuestionKey(busy({}), {state: 'waking', reason_code: 'cluster_refused'})).toBeNull();
    expect(waitingMessageQuestionKey(busy({}), null)).toBeNull();
    expect(waitingMessageQuestionKey({status: 409, error: {detail: {code: 'turn_in_flight'}}}, gone)).toBeNull();
    expect(waitingMessageQuestionKey(null, gone)).toBeNull();
  });
});

describe('jobRunsInVm', () => {
  it('reads the tier the workspace contract assigns', () => {
    expect(jobRunsInVm({workspace_contract: {assigned_backend: 'vm', state: 'waiting'}})).toBe(true);
    expect(jobRunsInVm({workspace_contract: {assigned_backend: 'sandbox', state: 'ready'}})).toBe(false);
    expect(jobRunsInVm({workspace_contract: {assigned_backend: 'virtual', state: 'ready'}})).toBe(false);
  });

  it('does not take a lifecycle state for a VM: a container job has one too', () => {
    expect(jobRunsInVm({
      workspace_contract: {assigned_backend: 'sandbox', state: 'waiting'},
      workspace_lifecycle: {state: 'suspended'},
    })).toBe(false);
    expect(jobRunsInVm({workspace_lifecycle: {state: 'suspended'}})).toBe(false);
  });

  it('says no without a contract or an assignment', () => {
    expect(jobRunsInVm({workspace_contract: {requested_backend: 'vm', state: 'invalid'}})).toBe(false);
    expect(jobRunsInVm({workspace_contract: undefined})).toBe(false);
    expect(jobRunsInVm(null)).toBe(false);
    expect(jobRunsInVm(undefined)).toBe(false);
  });
});
