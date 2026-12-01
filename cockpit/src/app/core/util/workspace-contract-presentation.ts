import {TranslocoService} from '@jsverse/transloco';
import {WorkspaceContractProjection} from '../models/api.model';
import {effectiveJobStatus, isTerminalJobStatus} from './job-status';

// A job that stopped and waits on nobody but a person: no runtime is expected.
const STOPPED_STATUSES: ReadonlySet<string> = new Set(['pending_review']);

interface WorkspaceTitleJob {
  status?: string | null;
  completion_outcome_kind?: string | null;
  workspace_recovery?: {state?: string | null} | null;
  workspace_contract?: WorkspaceContractProjection | null;
  vm_creation?: {state?: string | null; message?: string | null; resumable?: boolean} | null;
}

// The server's backend ids, under the names the creation forms give the
// workspace kinds ("sandbox" is the Container).
const TIER_KEYS: Readonly<Record<string, string>> = {
  sandbox: 'agentSettings.workspacePicker.mode.container',
  vm: 'agentSettings.workspacePicker.mode.vm',
  virtual: 'agentSettings.workspacePicker.mode.virtual',
  none: 'agentSettings.workspacePicker.mode.none',
};

// What is wrong with a workspace that is not ready, in a word or two.
const NOT_READY_KEYS: Readonly<Record<string, string>> = {
  waiting: 'jobs.workspace.notReady.waiting',
  failed: 'jobs.workspace.notReady.failed',
  mismatch: 'jobs.workspace.notReady.mismatch',
  invalid: 'jobs.workspace.notReady.invalid',
};

/** The i18n key of a workspace kind's product name, or null for an id the Cockpit does not know. */
export function workspaceTierKey(backend: string | null | undefined): string | null {
  return backend ? (TIER_KEYS[backend] ?? null) : null;
}

/** The product name of a backend id ("Container" for `sandbox`); an unknown id is shown as it is. */
function tierName(backend: string | null | undefined, transloco: TranslocoService): string | null {
  if (!backend) return null;
  const key = workspaceTierKey(backend);
  return key ? transloco.translate(key) : String(backend);
}

/**
 * Which kind of workspace the job has: the one it runs on, else the one it was
 * assigned, else the one it asked for. A job that never dispatched has only
 * the last.
 */
export function workspaceTier(
  contract: WorkspaceContractProjection | null | undefined,
): string | null {
  if (!contract) return null;
  const backend =
    contract.effective_backend || contract.assigned_backend || contract.requested_backend;
  return backend ? String(backend) : null;
}

/**
 * A stopped job with no runtime attached. Its sandbox or VM goes away once the
 * job stops, so this is the normal end state, not a fault: the summary names
 * the workspace kind and nothing else, and the line is not styled as a
 * warning. It does not claim the cleanup settled (the title keeps describing
 * that). A VM job with a creation record keeps the note and the warning.
 */
export function workspaceRuntimeAtRest(job: WorkspaceTitleJob | null | undefined): boolean {
  const workspace = job?.workspace_contract;
  if (!workspace || job?.workspace_recovery || job?.vm_creation) return false;
  if (workspace.effective_backend != null || workspace.state !== 'waiting') return false;
  const status = effectiveJobStatus(job);
  return isTerminalJobStatus(status) || STOPPED_STATUSES.has(status);
}

/**
 * The row's workspace line: the kind of workspace by its product name
 * ("Workspace: Container"), with a short note only while it is not ready.
 * What was requested, assigned and is in use is the hover text
 * ({@link workspaceContractTitle}).
 */
export function workspaceContractSummary(job: WorkspaceTitleJob | null | undefined, transloco: TranslocoService): string {
  const workspace = job?.workspace_contract;
  if (!workspace) return '';
  const tier = tierName(workspaceTier(workspace), transloco) ?? transloco.translate('jobs.workspace.unavailable');
  if (!workspaceContractWarns(job)) {
    return transloco.translate('jobs.workspace.summary', {tier});
  }
  const noteKey = NOT_READY_KEYS[workspace.state];
  return transloco.translate('jobs.workspace.summaryNotReady', {
    tier,
    note: noteKey ? transloco.translate(noteKey) : workspace.state,
  });
}

/** Warning style for a workspace that is not ready, except a stopped job at rest. */
export function workspaceContractWarns(job: WorkspaceTitleJob | null | undefined): boolean {
  const workspace = job?.workspace_contract;
  return !!workspace && workspace.state !== 'ready' && !workspaceRuntimeAtRest(job);
}

/**
 * The hover text of the workspace line: what the job asked for, what it was
 * assigned and what it runs on, then the runtime's state. It describes
 * availability without inferring whether terminal cleanup settled.
 */
export function workspaceContractTitle(job: WorkspaceTitleJob | null | undefined, transloco: TranslocoService): string {
  const workspace = job?.workspace_contract;
  if (!workspace) return '';
  const detail = transloco.translate('jobs.workspace.detail', {
    requested: tierName(workspace.requested_backend, transloco) ?? transloco.translate('jobs.workspace.default'),
    assigned: tierName(workspace.assigned_backend, transloco) ?? transloco.translate('jobs.workspace.unavailable'),
    effective: tierName(workspace.effective_backend, transloco) ?? transloco.translate('jobs.workspace.none'),
  });
  return `${detail}\n${workspaceStateText(job, workspace, transloco)}`;
}

function workspaceStateText(
  job: WorkspaceTitleJob | null | undefined,
  workspace: WorkspaceContractProjection,
  transloco: TranslocoService,
): string {
  if (
    isTerminalJobStatus(effectiveJobStatus(job)) &&
    workspace.assigned_backend === 'vm' &&
    workspace.state === 'waiting' &&
    workspace.failure === 'vm_runtime_not_ready'
  ) {
    if (job?.vm_creation?.state === 'cancel_requested' && job.vm_creation.message) {
      return transloco.translate('jobs.workspace.terminalUnavailableWithPending', {
        message: job.vm_creation.message,
      });
    }
    return transloco.translate('jobs.workspace.terminalUnavailable');
  }

  return transloco.translate('jobs.workspace.state', {
    state: workspace.state,
    failure: workspace.failure ?? transloco.translate('jobs.workspace.none'),
  });
}
