import {afterNextRender, DestroyRef, effect, inject, Injector, untracked} from '@angular/core';
import {TranslocoService} from '@jsverse/transloco';
import type {Turn} from '../../core/models/turn.model';
import {PersistentChatService} from '../../core/services/persistent-chat.service';
import {type SearchTarget, SearchTargetService} from '../../core/services/search-target.service';
import {AppToastService} from '../../ui/toast';
import {findWords} from './find-words';
import {findMessage, type FoundMessage, isForeignScroll, nextJumpStep, type ScrollMark} from './message-target';

/** How long the message stays tinted, and its words marked at least. */
const TINT_MS = 2_000;
/** Nothing has moved the message for this long: it stands. A picture above it can take seconds. */
const STANDS_MS = 10_000;
/** Room above a message that is shown from its top. */
const TOP_GAP_PX = 24;
/** The name in `::highlight()`, see styles/_search-target.scss. */
const HIGHLIGHT = 'search-target';

const MODIFIER_KEYS = new Set(['Shift', 'Control', 'Alt', 'Meta', 'AltGraph', 'CapsLock']);
const TEXTS = '.user-text, .user-attachment-name, .event-text, .turn-correction > span';

/** What the jump needs from the chat view. */
export interface JumpView {
    /** The scroll container of the transcript. */
    scroller(): HTMLElement;
    /** Stop keeping the end in view. Called before the window widens: a view
     *  that follows the end would jump there and shrink the window again. */
    stopFollowing(): void;
    /** Undo what keeps the turn itself folded. */
    reveal(turn: Turn): void;
    /** The message was put in place. */
    placed(): void;
    toLatest(): void;
}

interface Jump {
    readonly target: SearchTarget;
    turnNumber: number | null;
    /** The server answered after the click; undefined until the session is the right one. */
    fresh: boolean | undefined;
    asked: boolean;
    found: FoundMessage | null;
    /** Found in the server's answer, not only in the cached copy. */
    confirmed: boolean;
    placed: boolean;
}

/**
 * Brings one message of the session into view and holds it there.
 *
 * Once is not enough: text renders late, pictures arrive, code blocks fold, and
 * the history is painted twice (cache, then server) and its newest turn a third
 * time (replay). So the place is worked out again on every change, until the
 * reader does something or nothing has moved for {@link STANDS_MS}.
 *
 * Create it in an injection context. The view calls {@link place} when a size
 * changed and {@link ownsScroll} on every scroll event.
 */
export class MessageJump {
    private readonly chat = inject(PersistentChatService);
    private readonly targets = inject(SearchTargetService);
    private readonly toast = inject(AppToastService);
    private readonly transloco = inject(TranslocoService);
    private readonly injector = inject(Injector);

    private jump: Jump | null = null;
    private changes: MutationObserver | null = null;
    private standsTimer: ReturnType<typeof setTimeout> | null = null;
    private mark: ScrollMark | null = null;

    private tinted: HTMLElement | null = null;
    private tintTimer: ReturnType<typeof setTimeout> | null = null;

    constructor(private readonly view: JumpView) {
        effect(() => this.follow());
        inject(DestroyRef).onDestroy(() => {
            this.release();
            this.endTint();
        });
    }

    /** Whether the jump decides about the scroll position. */
    get holds(): boolean {
        return !!this.jump?.found;
    }

    /** True while a scroll event is the jump's own work; the reader's own scroll ends the jump. */
    ownsScroll(): boolean {
        if (!this.holds) return false;
        if (!isForeignScroll(this.mark, this.measure())) return true;
        this.release();
        return false;
    }

    /** The reader takes over, or the jump is done. What was found stays where it is. */
    release(): void {
        const jump = this.jump;
        if (!jump) return;
        this.jump = null;
        this.mark = null;
        this.changes?.disconnect();
        this.changes = null;
        if (this.standsTimer !== null) clearTimeout(this.standsTimer);
        this.standsTimer = null;
        for (const type of READER_EVENTS) window.removeEventListener(type, this.onReader, true);
        if (this.tintTimer === null) unmarkWords();
        this.targets.finish(jump.target);
    }

    /**
     * Put the message where it belongs, now. Called for every change of size or
     * content while the jump holds, so it must stay cheap and settle at once.
     */
    place(): void {
        const jump = this.jump;
        if (!jump?.found) return;
        const drawn = this.elementOf(jump.found);
        if (!drawn) return;

        const scroller = this.view.scroller();
        const words = wordsIn(drawn, jump.target.words);
        const first = words[0] ?? null;
        const element = first?.startContainer.parentElement?.closest<HTMLElement>('[data-event-id]') ?? drawn;
        let moved = element !== this.tinted;

        // Open first: what is folded has no place yet.
        moved = unfoldAround(first?.startContainer ?? drawn, scroller) || moved;
        markWords(words);
        if (element !== this.tinted) this.tint(element);

        if (first) scrollInsideBoxes(first, scroller);
        const box = scroller.getBoundingClientRect();
        const rect = first ? firstLine(first) : element.getBoundingClientRect();
        const wanted = first
            ? box.top + (scroller.clientHeight - rect.height) / 2
            : box.top + TOP_GAP_PX;
        if (Math.abs(rect.top - wanted) >= 1) {
            const before = scroller.scrollTop;
            // Never smooth: a glide would chase a place that still moves.
            scroller.scrollTo({top: before + rect.top - wanted, behavior: 'instant'});
            moved ||= Math.abs(scroller.scrollTop - before) >= 1;
        }
        this.mark = this.measure();
        // Turns can be one line each (an officer's quiet wakes). With less than
        // half a screen above it the message cannot come to the middle, and a
        // page that is at its top sends no scroll event to load more.
        if (scroller.scrollTop < scroller.clientHeight / 2 && this.chat.hasOlderTurns()) {
            this.chat.loadOlderTurns();
        }
        if (moved || !jump.placed) this.waitUntilItStands();
        jump.placed = true;
        this.targets.finish(jump.target);
        this.view.placed();
    }

    /** Runs in an effect: again for every change of the target, the conversation and the window. */
    private follow(): void {
        const target = this.targets.target();
        if (target && target !== this.jump?.target) this.begin(target);
        const jump = this.jump;
        if (!jump) return;
        // Asked for another page before this one got there.
        if (!target && !jump.placed) return this.release();

        const chat = this.chat;
        if (chat.threadId() !== jump.target.threadId) {
            // Not there yet, or the reader has left.
            if (jump.found) this.release();
            return;
        }
        const answer = chat.historyLoaded() ? chat.historyAnswer() : 'loading';
        jump.fresh ??= answer !== 'answered';
        const turns = chat.turns();
        chat.windowSize();
        untracked(() => this.step(jump, turns, answer));
    }

    private step(jump: Jump, turns: readonly Turn[], answer: ReturnType<typeof this.chat.historyAnswer>): void {
        const found = findMessage(turns, {messageId: jump.target.messageId, turnNumber: jump.turnNumber});
        switch (nextJumpStep(found, answer, jump.fresh ?? false)) {
            case 'go':
                return this.go(jump, found!, answer === 'answered');
            case 'wait':
                return;
            case 'ask':
                if (!jump.asked) void this.ask(jump);
                return;
            case 'gone':
                // Taken away later, by a rewind in another tab: no news for this reader.
                return jump.confirmed ? this.release() : this.gone(jump);
            case 'stay':
                return this.release();
        }
    }

    private begin(target: SearchTarget): void {
        this.release();
        this.endTint();
        this.jump = {
            target, turnNumber: target.turnNumber, fresh: undefined, asked: false,
            found: null, confirmed: false, placed: false,
        };
        for (const type of READER_EVENTS) {
            window.addEventListener(type, this.onReader, {capture: true, passive: true});
        }
    }

    private go(jump: Jump, found: FoundMessage, fromServer: boolean): void {
        const first = !jump.found;
        jump.found = found;
        jump.confirmed ||= fromServer;
        // The replay of the newest turn takes the message's id away; its number stays.
        if (found.turn.kind === 'assistant') jump.turnNumber ??= found.turn.turnNumber ?? null;
        this.view.stopFollowing();
        this.chat.showTurn(found.index);
        this.view.reveal(found.turn);
        if (first) {
            this.changes = new MutationObserver(() => this.place());
            this.changes.observe(this.view.scroller(), {childList: true, characterData: true, subtree: true});
            this.waitUntilItStands();
        }
        afterNextRender({mixedReadWrite: () => this.place()}, {injector: this.injector});
    }

    /** The conversation in this tab lacks the message, and was read before the click. */
    private async ask(jump: Jump): Promise<void> {
        jump.asked = true;
        const {threadId, messageId} = jump.target;
        const row = await this.chat.readStoredMessage(threadId, messageId);
        if (this.jump !== jump || jump.found) return;
        if (row === null) return this.gone(jump);
        if (row === 'unreachable') return this.release();
        // It exists. Without its turn in this tab there is nothing to show, and nothing to claim.
        jump.turnNumber = row.turnNumber;
        const found = findMessage(this.chat.turns(), {messageId, turnNumber: row.turnNumber});
        if (found) this.go(jump, found, true);
        else this.release();
    }

    private gone(jump: Jump): void {
        const wasShown = jump.placed;
        this.release();
        this.toast.info(this.transloco.translate('chat.messageGone'));
        if (wasShown) this.view.toLatest();
    }

    private readonly onReader = (event: Event): void => {
        // A held Enter that opened the result repeats, and a modifier alone does nothing.
        if (event instanceof KeyboardEvent && (event.repeat || MODIFIER_KEYS.has(event.key))) return;
        if (this.jump?.placed) this.release();
        // Before the message is there, only somebody who writes has moved on.
        else if (event.type === 'keydown' && isTextField(event.target)) this.release();
    };

    private waitUntilItStands(): void {
        if (this.standsTimer !== null) clearTimeout(this.standsTimer);
        this.standsTimer = setTimeout(() => {
            // The server's answer still replaces what is painted.
            if (this.chat.historyAnswer() === 'loading') this.waitUntilItStands();
            else this.release();
        }, STANDS_MS);
    }

    private measure(): ScrollMark {
        const {scrollTop, scrollHeight, clientHeight} = this.view.scroller();
        return {top: scrollTop, height: scrollHeight, view: clientHeight};
    }

    private elementOf({turn, event}: FoundMessage): HTMLElement | null {
        const scroller = this.view.scroller();
        return (event && withData(scroller, 'eventId', event.id)) ?? withData(scroller, 'turnId', turn.id);
    }

    private tint(element: HTMLElement): void {
        this.endTint(true);
        this.tinted = element;
        element.classList.add('search-target', 'search-target--lit');
        element.tabIndex = -1;
        element.focus({preventScroll: true});
        this.tintTimer = setTimeout(() => {
            this.tintTimer = null;
            element.classList.remove('search-target--lit');
            if (!this.jump) unmarkWords();
        }, TINT_MS);
    }

    private endTint(keepWords = false): void {
        if (this.tintTimer !== null) clearTimeout(this.tintTimer);
        this.tintTimer = null;
        this.tinted?.classList.remove('search-target', 'search-target--lit');
        this.tinted = null;
        if (!keepWords) unmarkWords();
    }
}

const READER_EVENTS = ['wheel', 'touchstart', 'pointerdown', 'keydown'] as const;

function isTextField(target: EventTarget | null): boolean {
    return target instanceof HTMLElement &&
        (target.isContentEditable || target.matches('input, textarea, select'));
}

/** By comparison, not by selector: ids are data. */
function withData(root: HTMLElement, key: 'turnId' | 'eventId', id: string): HTMLElement | null {
    const name = key === 'turnId' ? 'data-turn-id' : 'data-event-id';
    for (const element of root.querySelectorAll<HTMLElement>(`[${name}]`)) {
        if (element.dataset[key] === id) return element;
    }
    return null;
}

function wordsIn(element: HTMLElement, words: readonly string[]): Range[] {
    if (!words.length) return [];
    if (element.matches(TEXTS)) return findWords(element, words);
    return Array.from(element.querySelectorAll(TEXTS), (text) => findWords(text, words)).flat();
}

/** @returns whether anything had to be opened */
function unfoldAround(node: Node, scroller: HTMLElement): boolean {
    let opened = false;
    for (let at = node.parentElement; at && at !== scroller; at = at.parentElement) {
        if (at instanceof HTMLDetailsElement && !at.open) opened = at.open = true;
    }
    return opened;
}

function firstLine(range: Range): DOMRect {
    return range.getClientRects()[0] ?? range.getBoundingClientRect();
}

/** Long lines of code and wide tables scroll in a box of their own. */
function scrollInsideBoxes(range: Range, scroller: HTMLElement): void {
    for (let at = range.startContainer.parentElement; at && at !== scroller; at = at.parentElement) {
        if (at.scrollWidth <= at.clientWidth || !/auto|scroll/.test(getComputedStyle(at).overflowX)) continue;
        const box = at.getBoundingClientRect();
        const rect = firstLine(range);
        if (rect.left >= box.left && rect.right <= box.right) continue;
        at.scrollLeft += rect.left - box.left - (at.clientWidth - rect.width) / 2;
    }
}

/** Marks without touching the page's elements. A browser without them shows the tint alone. */
function markWords(words: readonly Range[]): void {
    if (!words.length || typeof Highlight === 'undefined' || !CSS.highlights) return unmarkWords();
    CSS.highlights.set(HIGHLIGHT, new Highlight(...words));
}

function unmarkWords(): void {
    if (typeof CSS !== 'undefined') CSS.highlights?.delete(HIGHLIGHT);
}
