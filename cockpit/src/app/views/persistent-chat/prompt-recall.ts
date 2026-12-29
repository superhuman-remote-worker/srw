import type {SessionSubmission} from '../../core/models/session-submission.model';
import type {Turn} from '../../core/models/turn.model';
import {parseAttachmentHint} from '../../core/services/upload-stage';

export interface RecalledPrompt {
    text: string;
    item?: SessionSubmission;
}

/** A snapshot for one pass through history. Never re-index the selected
 * message when a new turn streams in or a follow-up is picked up. */
export function recallPrompts(
    pending: readonly SessionSubmission[],
    turns: readonly Turn[],
    outboxIds: ReadonlySet<string>,
): RecalledPrompt[] {
    const prompts: RecalledPrompt[] = [];
    // The submissions reader orders the two lanes together by ordinal.
    for (let i = pending.length - 1; i >= 0; i--) {
        const item = pending[i];
        if (item.state === 'waiting' || item.state === 'paused' || item.state === 'held') {
            prompts.push({item, text: parseAttachmentHint(item.content).text});
        }
    }
    // The transcript includes optimistic bubbles for unconfirmed sends.
    // Delivered turns already separate uploaded files from the user's text.
    for (let i = turns.length - 1; i >= 0; i--) {
        const turn = turns[i];
        if (turn.kind === 'user' && !outboxIds.has(turn.id) && turn.content.trim()) {
            prompts.push({text: turn.content});
        }
        if (turn.kind !== 'assistant') continue;
        for (let j = turn.events.length - 1; j >= 0; j--) {
            const event = turn.events[j];
            if (event.kind === 'correction' && event.content.trim()) prompts.push({text: event.content});
        }
    }
    return prompts;
}

/** Keep cursor movement inside multiline and soft-wrapped text native. */
export function atRecallBoundary(el: HTMLTextAreaElement, up: boolean): boolean {
    const caret = el.selectionStart;
    if (caret !== el.selectionEnd) return false;
    if (caret === (up ? 0 : el.value.length)) return true;
    if (el.value.includes('\n')) return false;
    const style = getComputedStyle(el);
    const height = el.scrollHeight - parseFloat(style.paddingTop) - parseFloat(style.paddingBottom);
    return !el.scrollHeight || height < 2 * parseFloat(style.lineHeight);
}
