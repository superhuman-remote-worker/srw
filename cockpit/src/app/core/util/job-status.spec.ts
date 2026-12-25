import {describe, expect, it} from 'vitest';
import {canResumeFromJobsList, canResumeJobStatus, heldCopy, jobBadgeKey, pausedCopy, pausedWait} from './job-status';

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
        expect(canResumeFromJobsList({...paused, freeze_type: 'vm_upgrade_required', held_by: null})).toBe(false);
        expect(canResumeFromJobsList({...paused, workspace_lifecycle: {state: 'waking', reason_code: 'last_volume_busy'}})).toBe(false);
        // Not known who holds the job: Resume is offered in doubt.
        expect(canResumeFromJobsList({...paused, workspace_creation: startup('starting', 'scheduled')})).toBe(true);
        expect(canResumeFromJobsList({...paused, held_by: null})).toBe(false);
        expect(canResumeFromJobsList({...paused, held_by: 'public_pause'})).toBe(true);
        expect(canResumeFromJobsList({...paused, held_by: 'worker_execution_outcome_unknown'})).toBe(false);
        expect(canResumeFromJobsList({...paused, held_by: 'completion_report_parked'})).toBe(false);
        expect(canResumeFromJobsList({...paused, held_by: null, held_by_job_id: 'parent-1'})).toBe(false);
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
        ['the last Pod, which has not stopped', {workspace_lifecycle: {state: 'suspended', reason_code: 'last_pod_stopping'} as never}, 'workspace'],
        ['a Resume, because its project was archived', {freeze_data: {freeze_type: 'project_archived'}}, 'resume'],
        ['a Resume, as the row of the list says it', {freeze_type: 'project_archived'}, 'resume'],
        ['a Resume, because its agent was lost three times', {freeze_data: '{"freeze_type":"redispatch_livelock"}'}, 'resume'],
        ['a Resume, because the start of its VM stopped', vm('attention', true), 'resume'],
        ['the decision about a VM', {freeze_data: {freeze_type: 'vm_upgrade_required'}}, 'decision'],
        ['something no Resume changes: an image that is not valid', {workspace_creation: startup('attention', 'invalid_image')}, 'blocked'],
        ['something no Resume changes: a VM', vm('attention'), 'blocked'],
    ] as const)('nobody holds it, and it waits for %s', (_what, job, wait) => {
        expect(pausedWait({...job, held_by: null})).toBe(wait);
    });

    it('waits for a Resume while somebody holds it, whatever starts', () => {
        const held_by = 'public_pause';
        expect(pausedWait({held_by})).toBe('resume');
        expect(pausedWait({held_by, workspace_creation: startup('starting', 'scheduled')})).toBe('resume');
        // The start of a VM takes no Resume, so there is none to offer.
        expect(pausedWait({held_by, ...vm('reconciling')})).toBe('blocked');
        expect(pausedWait({held_by: 'worker_execution_outcome_unknown'})).toBe('blocked');
        expect(pausedWait({held_by: 'completion_report_parked'})).toBe('blocked');
    });

    it('takes only the freeze for a question about a VM, not every open request', () => {
        // A root command: whoever pauses the job while it is asked goes on with it.
        const asked = {status: 'paused', pending_approval_request_id: 'request-1'};
        expect(pausedWait({...asked, held_by: 'public_pause'})).toBe('resume');
        expect(pausedWait({...asked, held_by: null})).toBe('agent');
        expect(pausedWait({...asked, held_by: null, freeze_type: 'vm_upgrade_required'})).toBe('decision');
    });

    it('looks at an archived project before the start of its VM', () => {
        const archived = {held_by: null, freeze_type: 'project_archived'};
        expect(pausedWait({...archived, ...vm('reconciling')})).toBe('resume');
        // The server refuses a Resume while the image of a container is not valid.
        expect(pausedWait({...archived, workspace_creation: startup('attention', 'invalid_image')})).toBe('blocked');
        expect(pausedWait({held_by: 'worker_execution_outcome_unknown', freeze_type: 'project_archived'})).toBe('blocked');
    });

    it('waits for a stopped parent once nothing of its own stops it', () => {
        const below = {held_by: null, held_by_job_id: 'parent-1'};
        expect(pausedWait(below)).toBe('parent');
        expect(pausedWait({...below, error_message: 'The VM of this job stopped answering.'})).toBe('parent');
        expect(pausedWait({...below, ...vm('reconciling')})).toBe('parent');
        // An archived project stops parent and subjob alike, each until its own Resume.
        expect(pausedWait({...below, freeze_type: 'project_archived'})).toBe('resume');
        expect(pausedWait({...below, ...held('wake_held')})).toBe('resume');
        expect(pausedWait({...below, ...vm('attention')})).toBe('blocked');
        expect(pausedWait({...below, freeze_type: 'vm_upgrade_required'})).toBe('decision');
    });
});

describe('jobBadgeKey', () => {
    it('says what a paused job waits for when no Resume is asked for', () => {
        const paused = {status: 'paused', held_by: null};
        expect(jobBadgeKey(paused)).toBe('jobResult.queued');
        expect(jobBadgeKey({...paused, workspace_creation: startup('starting', 'scheduled')})).toBe('jobs.lifecycle.state.waking');
        expect(jobBadgeKey({...paused, freeze_type: 'vm_upgrade_required'})).toBe('jobs.status.waiting_approval');
        expect(jobBadgeKey({...paused, held_by: 'public_pause'})).toBe('jobs.status.paused');
        expect(jobBadgeKey({...paused, held_by_job_id: 'parent-1'})).toBe('jobs.status.paused');
    });

    it('is the status of any other job', () => {
        expect(jobBadgeKey({status: 'processing', held_by: null})).toBe('jobs.status.processing');
        expect(jobBadgeKey({status: 'paused', held_by: null, workspace_recovery: {state: 'recovering'}})).toBe('jobs.status.recovering_workspace');
        expect(jobBadgeKey({status: 'something_new', held_by: null})).toBeNull();
    });
});

describe('heldCopy', () => {
    const paused = {status: 'paused', held_by: null};
    const below = {...paused, held_by_job_id: 'parent-1'};

    it('names what stops a paused job from outside of it', () => {
        expect(heldCopy(below)).toEqual({key: 'jobs.detail.parentStopped'});
        expect(heldCopy({...paused, held_by: 'completion_report_parked'})).toEqual({key: 'jobs.detail.reportParked'});
        expect(heldCopy({...below, freeze_type: 'project_archived'})).toEqual({key: 'jobs.detail.projectArchived'});
        expect(heldCopy({...paused, held_by: 'completion_report_parked', freeze_type: 'project_archived'})).toEqual({key: 'jobs.detail.reportParked'});
    });

    it('says nothing for a job that is held in another way, or not paused', () => {
        expect(heldCopy({...paused, held_by: 'public_pause'})).toBeNull();
        expect(heldCopy(paused)).toBeNull();
        expect(heldCopy({...below, status: 'created'})).toBeNull();
        expect(heldCopy({...below, workspace_recovery: {state: 'recovering'}})).toBeNull();
        expect(heldCopy({status: 'processing', freeze_type: 'project_archived'})).toBeNull();
        // The text ends with "continue the job", which the server refuses in these.
        expect(heldCopy({...paused, freeze_type: 'project_archived', workspace_creation: startup('attention', 'invalid_image')})).toBeNull();
        expect(heldCopy({...paused, held_by: 'worker_execution_outcome_unknown', freeze_type: 'project_archived'})).toBeNull();
        expect(heldCopy(null)).toBeNull();
    });

    it('takes the freeze of the full job only from a server whose list has none', () => {
        const freeze_data = {freeze_type: 'project_archived'};
        expect(heldCopy({status: 'paused', freeze_data})).toEqual({key: 'jobs.detail.projectArchived'});
        expect(heldCopy({...paused, freeze_type: null, freeze_data})).toBeNull();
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
        expect(pausedCopy({status: 'paused', freeze_data: {freeze_type: 'project_archived'}})).toEqual({key: 'jobs.detail.projectArchived'});
        expect(pausedCopy({status: 'paused', held_by: null, held_by_job_id: 'parent-1', workspace_lifecycle: {state: 'suspended', reason_code: null}}))
            .toEqual({key: 'jobs.detail.parentStopped'});
        expect(pausedCopy({held_by: null, workspace_lifecycle: {state: 'suspended', reason_code: 'last_pod_stopping'}}))
            .toEqual({key: 'jobs.lifecycle.reason.lastPodStopping'});
    });

    it('leaves the rest to the text of the server', () => {
        expect(pausedCopy({})).toBeNull();
        // Asleep while a person holds the job: that is not why it is paused.
        expect(pausedCopy({held_by: 'public_pause', workspace_lifecycle: {state: 'suspended', reason_code: 'last_pod_stopping'}})).toBeNull();
    });
});
