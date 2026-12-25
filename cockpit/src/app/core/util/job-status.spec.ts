import {describe, expect, it} from 'vitest';
import {canResumeFromJobsList, canResumeJobStatus, pausedCopy, pausedWait} from './job-status';

const startup = (state: 'observing' | 'waiting_capacity' | 'starting' | 'attention', reason_code: string) =>
    ({state, reason_code}) as never;

describe('canResumeFromJobsList', () => {
    it('offers Resume on stopped and paused jobs', () => {
        for (const status of ['failed', 'cancelled', 'paused']) {
            expect(canResumeFromJobsList({status}), status).toBe(true);
        }
    });

    it('offers no Resume on a created job the dispatcher is starting', () => {
        expect(canResumeFromJobsList({status: 'created'})).toBe(false);
        for (const [state, reason] of [
            ['observing', 'observation_pending'],
            ['waiting_capacity', 'scheduler_unschedulable'],
            ['starting', 'scheduled'],
        ] as const) {
            expect(canResumeFromJobsList({status: 'created', workspace_creation: startup(state, reason)}), state)
                .toBe(false);
        }
    });

    it('offers Resume on a created job only for startup attention a Resume repairs', () => {
        for (const reason of ['pull_deadline', 'readiness_deadline', 'ssh_deadline']) {
            expect(canResumeFromJobsList({status: 'created', workspace_creation: startup('attention', reason)}), reason)
                .toBe(true);
        }
        for (const reason of ['invalid_image', 'invalid_configuration', 'container_exited']) {
            expect(canResumeFromJobsList({status: 'created', workspace_creation: startup('attention', reason)}), reason)
                .toBe(false);
        }
    });

    it('follows a VM creation retry on its own flag', () => {
        expect(canResumeFromJobsList({status: 'created', vm_creation: {resumable: true}})).toBe(true);
        expect(canResumeFromJobsList({status: 'created', vm_creation: {resumable: false}})).toBe(false);
        expect(canResumeFromJobsList({status: 'processing', vm_creation: {resumable: true}})).toBe(false);
    });

    it('offers no Resume on running, finished, recovering or blocked jobs', () => {
        for (const status of ['processing', 'completed', 'pending_review', 'waiting']) {
            expect(canResumeFromJobsList({status}), status).toBe(false);
        }
        expect(canResumeFromJobsList({status: 'failed', workspace_recovery: {state: 'recovering'}})).toBe(false);
        expect(canResumeFromJobsList({status: 'cancelled', completion_outcome_kind: 'blocked_undelivered'})).toBe(false);
        expect(canResumeFromJobsList(null)).toBe(false);
    });

    it('offers no Resume on a paused job that the server would refuse or that starts by itself', () => {
        const paused = {status: 'paused'};
        expect(canResumeFromJobsList({...paused, workspace_creation: startup('attention', 'invalid_image')})).toBe(false);
        expect(canResumeFromJobsList({...paused, pending_approval: true})).toBe(false);
        expect(canResumeFromJobsList({...paused, workspace_lifecycle: {state: 'waking', reason_code: 'last_volume_busy'}})).toBe(false);
        // The list does not know who holds a job, so it offers Resume in doubt.
        expect(canResumeFromJobsList({...paused, workspace_creation: startup('starting', 'scheduled')})).toBe(true);
        expect(canResumeFromJobsList(paused, null)).toBe(false);
        expect(canResumeFromJobsList(paused, 'public_pause')).toBe(true);
        expect(canResumeFromJobsList(paused, 'worker_execution_outcome_unknown')).toBe(false);
    });

    it('keeps the transcript card narrower than the list', () => {
        expect(canResumeJobStatus('paused')).toBe(false);
        expect(canResumeJobStatus('created')).toBe(false);
    });
});

describe('pausedWait', () => {
    const held = (state: string) => ({workspace_lifecycle: {state, reason_code: 'restore_failed'} as never});
    const vm = (state: string, resumable = false) => ({vm_creation: {state, resumable}});

    it.each([
        ['an agent', {}, 'agent'],
        ['the server, which says why', {error_message: 'The VM of this job stopped answering.'}, 'server'],
        ['the storage of its last run', {workspace_lifecycle: {state: 'waking', reason_code: 'last_volume_busy'} as never}, 'workspace'],
        ['a workspace that starts', {workspace_creation: startup('starting', 'scheduled')}, 'workspace'],
        ['a start that is tried again by itself',
            {workspace_creation: {...startup('attention', 'ssh_deadline') as object, automatic_retries_left: 1} as never}, 'workspace'],
        ['its VM, which starts', {...vm('reconciling'), error_message: 'Waiting for VM capacity.'}, 'workspace'],
        ['a Resume, because its workspace did not come back', held('wake_held'), 'resume'],
        ['a Resume, because its start ran out of time',
            {workspace_creation: {...startup('attention', 'ssh_deadline') as object, automatic_retries_left: 0} as never}, 'resume'],
        ['a Resume, because its project was archived', {freeze_data: {freeze_type: 'project_archived'}}, 'resume'],
        ['a Resume, because its agent was lost three times', {freeze_data: '{"freeze_type":"redispatch_livelock"}'}, 'resume'],
        ['a Resume, because the start of its VM stopped', vm('attention', true), 'resume'],
        ['the decision about a VM', {freeze_data: {freeze_type: 'vm_upgrade_required'}}, 'decision'],
        ['something no Resume changes: an image that is not valid', {workspace_creation: startup('attention', 'invalid_image')}, 'blocked'],
        ['something no Resume changes: a VM', vm('attention'), 'blocked'],
    ] as const)('nobody holds it, and it waits for %s', (_what, job, wait) => {
        expect(pausedWait(job, null)).toBe(wait);
    });

    it('waits for a Resume while somebody holds it, whatever starts', () => {
        expect(pausedWait({}, 'public_pause')).toBe('resume');
        expect(pausedWait({workspace_creation: startup('starting', 'scheduled')}, 'public_pause')).toBe('resume');
        // The start of a VM takes no Resume, so there is none to offer.
        expect(pausedWait(vm('reconciling'), 'public_pause')).toBe('blocked');
        expect(pausedWait({}, 'worker_execution_outcome_unknown')).toBe('blocked');
    });
});

describe('pausedCopy', () => {
    it('gives the texts of the jobs list', () => {
        expect(pausedCopy({workspace_lifecycle: {state: 'wake_held', reason_code: 'volume_missing'}}))
            .toEqual({key: 'jobs.lifecycle.reason.volumeMissing'});
        expect(pausedCopy({workspace_lifecycle: {state: 'waking', reason_code: 'last_volume_busy'}}))
            .toEqual({key: 'jobs.lifecycle.reason.lastVolumeBusy'});
        expect(pausedCopy({workspace_creation: {
            stage: 'readiness', state: 'attention', reason_code: 'container_exited', readiness_deadline_at: null, exit_code: 3,
        }})).toEqual({key: 'workspaceCreation.containerExited', params: {exitCode: 3}});
        expect(pausedCopy({freeze_data: {freeze_type: 'project_archived'}})).toEqual({key: 'jobs.detail.projectArchived'});
    });

    it('leaves the rest to the text of the server', () => {
        expect(pausedCopy({})).toBeNull();
        // Asleep while a person holds the job: that is not why it is paused.
        expect(pausedCopy({workspace_lifecycle: {state: 'suspended', reason_code: 'last_pod_stopping'}})).toBeNull();
    });
});
