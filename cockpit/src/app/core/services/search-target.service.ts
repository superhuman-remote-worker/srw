import {Injectable, signal} from '@angular/core';

/** One message of one session that a person asked to see. */
export interface SearchTarget {
    threadId: string;
    /** The `thread_messages` row id. */
    messageId: string;
    /** The turn the row belongs to: text that streamed into this tab carries no row id. */
    turnNumber: number | null;
    /** The searched words, lower-cased plain text; a phrase is one element with spaces. */
    words: readonly string[];
}

/** The query of `/sessions/<id>?message=<message id>&turn=<turn number>`. */
export const MESSAGE_PARAM = 'message';
export const TURN_PARAM = 'turn';

/**
 * Carries "open this session at this message" from a link to the chat.
 *
 * The address names the message. The words travel beside it, through
 * {@link hand}, so they never stand in an address; a link that was opened in a
 * new tab has none and leads to the top of the message.
 */
@Injectable({providedIn: 'root'})
export class SearchTargetService {
    private handed: SearchTarget | null = null;
    private readonly wanted = signal<SearchTarget | null>(null);

    /** Where the chat has yet to go. Null once it is there, or has given up. */
    readonly target = this.wanted.asReadonly();

    /** Hand over the words of a result. Call it just before the router navigates to its link. */
    hand(target: SearchTarget): void {
        this.handed = target;
        // The router ignores a second click on an address that still names the
        // message, so a jump under way takes the new words from here.
        const open = this.wanted();
        if (open && isSame(open, target)) {
            this.open(target.threadId, target.messageId, target.turnNumber);
        }
    }

    /** The address names a message. Every call is a new request, also for the same message. */
    open(threadId: string, messageId: string, turnNumber: number | null): void {
        const asked = {threadId, messageId};
        const handed = this.handed && isSame(this.handed, asked) ? this.handed : null;
        this.handed = null;
        this.wanted.set({
            ...asked,
            turnNumber: turnNumber ?? handed?.turnNumber ?? null,
            words: handed?.words ?? [],
        });
    }

    /** The chat is there or gave up. Without a target: whatever was asked for no longer counts. */
    finish(target?: SearchTarget): void {
        if (!target || this.wanted() === target) this.wanted.set(null);
    }
}

function isSame(
    a: Pick<SearchTarget, 'threadId' | 'messageId'>,
    b: Pick<SearchTarget, 'threadId' | 'messageId'>,
): boolean {
    return a.threadId === b.threadId && a.messageId === b.messageId;
}

/** `?turn=` as a number; anything else than a turn number is as good as none. */
export function parseTurnParam(value: string | null | undefined): number | null {
    return value && /^\d{1,9}$/.test(value) ? Number(value) : null;
}
