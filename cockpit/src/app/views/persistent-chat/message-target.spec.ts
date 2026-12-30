import {describe, expect, it} from 'vitest';
import type {AssistantTurn, ConversationState, Turn, TurnEvent} from '../../core/models/turn.model';
import {historyToTurns} from '../../core/services/persistent-chat.service';
import {reduce} from '../../core/services/turn-reducer';
import {findMessage, type FoundMessage, isForeignScroll, mayHoldUnnamedText, nextJumpStep} from './message-target';

const row = (id: string, role: string, turn: number, content: string, extra = {}) => ({
    id, role, content, tool_calls: null, turn_number: turn, created_at: '2026-12-03T07:00:00Z', ...extra,
});
const HISTORY = [
    row('u1', 'human', 1, 'question'),
    row('a1', 'ai', 1, 'first row'),
    row('c1', 'correction', 1, 'no, the other one'),
    row('a2', 'ai', 1, 'second row', {thinking: 'hm'}),
    row('u2', 'human', 2, 'and now?'),
    row('a3', 'ai', 2, 'answer'),
    row('t4', 'ai', 3, '', {thinking: 'only a thought'}),
];
const find = (turns: readonly Turn[], messageId: string, turnNumber: number | null = null) =>
    findMessage(turns, {messageId, turnNumber});
const said = (found: FoundMessage | null) =>
    found?.event && 'content' in found.event ? found.event.content : null;

describe('findMessage', () => {
    const turns = historyToTurns(HISTORY as never);

    it('finds what a person wrote', () => {
        expect(find(turns, 'u2')).toMatchObject({index: 2, turn: {id: 'u2'}, event: null, exact: true});
    });

    it('finds every row of a turn, not only the first, whose id is the turn’s', () => {
        expect(said(find(turns, 'a1'))).toBe('first row');
        expect(said(find(turns, 'a2'))).toBe('second row');
        expect(find(turns, 'a2')).toMatchObject({index: 1, turn: {id: 'a1'}, exact: true});
    });

    it('finds a correction, and a row that is only a thought', () => {
        expect(said(find(turns, 'c1'))).toBe('no, the other one');
        expect(said(find(turns, 't4'))).toBe('only a thought');
    });

    it('takes the id before the number, whatever the number says', () => {
        expect(find(turns, 'a1', 2)).toMatchObject({index: 1, exact: true});
    });

    it('falls back to the turn, and says so', () => {
        expect(find(turns, 'nobody', 2)).toMatchObject({index: 3, turn: {id: 'a3'}, event: null, exact: false});
        expect(find(turns, 'nobody', 9)).toBeNull();
        expect(find(turns, 'nobody')).toBeNull();
    });

    it('finds the newest turn after the event log rebuilt it under another id', () => {
        let state: ConversationState = {threadId: 't', turns, activeAssistantTurnId: null};
        state = reduce(state, {type: 'turn_started', turnId: '2', startedAt: 1});
        state = reduce(state, {type: 'token', content: 'answer', timestamp: 2} as never);
        state = reduce(state, {type: 'turn_completed', turnId: '2', finishedAt: 3});
        expect(state.turns.some((t) => t.id === 'a3'), 'the id of history is gone').toBe(false);
        expect(find(state.turns, 'a3', 2)).toMatchObject({index: 3, turn: {id: '2'}, exact: false});
    });

    it('finds text that streamed into this tab, also when its start was missed', () => {
        const live = (id: string, turnNumber?: number): Turn =>
            ({kind: 'assistant', id, turnNumber, events: [], status: 'done', startedAt: 0});
        expect(find([...turns, live('4', 4)], 'new-row', 4)).toMatchObject({turn: {id: '4'}, exact: false});
        expect(find([...turns, live('4')], 'new-row', 4)).toMatchObject({turn: {id: '4'}, exact: false});
    });
});

describe('nextJumpStep', () => {
    const turn = (events: Partial<TurnEvent>[], status = 'done') =>
        ({kind: 'assistant', id: 'a', turnNumber: 1, events, status, startedAt: 0}) as unknown as AssistantTurn;
    const named = turn([{kind: 'text', messageId: 'm'}]);
    const unnamed = turn([{kind: 'text'}]);
    const at = (t: Turn, exact = false): FoundMessage => ({index: 0, turn: t, event: null, exact});

    it('goes as soon as the message is there, also in the cached copy', () => {
        for (const answer of ['loading', 'answered', 'failed'] as const) {
            expect(nextJumpStep(at(named, true), answer, true)).toBe('go');
        }
    });

    it('waits for the server before it says anything about a missing one', () => {
        expect(nextJumpStep(null, 'loading', true)).toBe('wait');
        expect(nextJumpStep(at(unnamed), 'loading', true)).toBe('wait');
        expect(nextJumpStep(null, 'answered', true)).toBe('gone');
    });

    it('does not take a server that was not reached for a proof', () => {
        expect(nextJumpStep(null, 'failed', true)).toBe('stay');
        expect(nextJumpStep(at(named), 'failed', true)).toBe('go');
    });

    it('asks when the answer is older than the click', () => {
        expect(nextJumpStep(null, 'answered', false)).toBe('ask');
    });

    it('trusts the number only where a row can be without its id', () => {
        expect(nextJumpStep(at(unnamed), 'answered', true)).toBe('go');
        // Every row of this turn is known, and the message is none of them: a
        // later turn took the number after a rewind.
        expect(nextJumpStep(at(named), 'answered', true)).toBe('gone');
        expect(mayHoldUnnamedText(turn([], 'streaming'))).toBe(true);
    });
});

describe('isForeignScroll', () => {
    const ours = {top: 100, height: 1000, view: 400};

    it('is a new position at the same sizes', () => {
        expect(isForeignScroll(ours, {...ours, top: 60})).toBe(true);
        expect(isForeignScroll(ours, {...ours, top: 100.6})).toBe(false);
        expect(isForeignScroll(null, ours)).toBe(false);
    });

    it('is not what the browser does when the content gets shorter', () => {
        expect(isForeignScroll(ours, {top: 60, height: 460, view: 400})).toBe(false);
        expect(isForeignScroll(ours, {top: 60, height: 1000, view: 300})).toBe(false);
    });
});
