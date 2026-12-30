import type {SearchTarget} from '../../core/services/search-target.service';
import type {HistoryAnswer} from '../../core/services/persistent-chat.service';
import {type AssistantTurn, isText, type Turn, type TurnEvent} from '../../core/models/turn.model';

/** Where a message stands in the loaded conversation. */
export interface FoundMessage {
    /** Position in the list that was searched. */
    index: number;
    turn: Turn;
    /** The part of an assistant turn the message is; null when only the turn is known. */
    event: TurnEvent | null;
    /** Found by its id, not by the number of its turn. */
    exact: boolean;
}

/**
 * Find a stored message in the conversation: the user turn with its id, then
 * the text, correction or thought with its id, then the turn with its number.
 *
 * The number is needed because text that streamed into this tab carries no
 * message id, and because the replay of the newest turn after a cold load
 * drops the ids that history had given it.
 */
export function findMessage(
    turns: readonly Turn[],
    {messageId, turnNumber}: Pick<SearchTarget, 'messageId' | 'turnNumber'>,
): FoundMessage | null {
    let byNumber: FoundMessage | null = null;
    for (let index = turns.length - 1; index >= 0; index--) {
        const turn = turns[index];
        if (turn.kind === 'user' && turn.id === messageId) {
            return {index, turn, event: null, exact: true};
        }
        if (turn.kind !== 'assistant') continue;
        const event = eventOf(turn, messageId);
        if (event) return {index, turn, event, exact: true};
        // A turn whose start this tab missed has its number only as its id.
        if (!byNumber && turnNumber !== null &&
            (turn.turnNumber === turnNumber || turn.id === String(turnNumber))) {
            byNumber = {index, turn, event: null, exact: false};
        }
    }
    return byNumber;
}

/** One row can be a thought and a text. Search reads what was said, so the text comes first. */
function eventOf(turn: AssistantTurn, messageId: string): TurnEvent | null {
    let thought: TurnEvent | null = null;
    for (const event of turn.events) {
        if (event.kind === 'text' && event.messageId === messageId) return event;
        if (event.kind === 'correction' && event.id === messageId) return event;
        if (event.kind === 'thought' && event.messageId === messageId) thought ??= event;
    }
    return thought;
}

/** Whether a turn can hold a message whose id this tab was never told. */
export function mayHoldUnnamedText(turn: Turn): boolean {
    return turn.kind === 'assistant' &&
        (turn.status === 'streaming' || turn.events.some((e) => isText(e) && !e.messageId));
}

/**
 * - `go`: show it
 * - `wait`: the server has not answered yet, and the cached copy may lack it
 * - `ask`: the server's answer is older than the click, so it proves nothing
 * - `gone`: the server was asked, and the session does not hold the message
 * - `stay`: not found, and nobody can say that it is gone
 */
export type JumpStep = 'go' | 'wait' | 'ask' | 'gone' | 'stay';

/** @param fresh whether the server gave its answer after the message was asked for */
export function nextJumpStep(
    found: FoundMessage | null,
    answer: HistoryAnswer,
    fresh: boolean,
): JumpStep {
    if (found?.exact) return 'go';
    if (answer === 'loading') return 'wait';
    // A turn read from the server names all its rows. If the message is not
    // among them it is gone, also when a later turn took the number after a
    // rewind.
    if (found && (answer === 'failed' || mayHoldUnnamedText(found.turn))) return 'go';
    if (answer === 'failed') return 'stay';
    return fresh ? 'gone' : 'ask';
}

/** The place of the last scroll the jump made, and the sizes it was made for. */
export interface ScrollMark {
    top: number;
    height: number;
    view: number;
}

/**
 * Whether somebody else scrolled: the position changed, the sizes did not. A
 * browser also moves the position when the content gets shorter; that comes
 * with a new size and is no wish of the reader.
 */
export function isForeignScroll(ours: ScrollMark | null, now: ScrollMark): boolean {
    return ours !== null &&
        Math.abs(now.height - ours.height) < 1 &&
        Math.abs(now.view - ours.view) < 1 &&
        Math.abs(now.top - ours.top) > 1;
}
