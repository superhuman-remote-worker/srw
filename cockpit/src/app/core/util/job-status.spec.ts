import {describe, expect, it} from 'vitest';
import {canResumeFromJobsList, canResumeJobStatus} from './job-status';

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

    it('keeps the transcript card narrower than the list', () => {
        expect(canResumeJobStatus('paused')).toBe(false);
        expect(canResumeJobStatus('created')).toBe(false);
    });
});
