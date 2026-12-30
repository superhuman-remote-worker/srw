import {signal} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {TranslocoService} from '@jsverse/transloco';
import {afterEach, beforeEach, describe, expect, it, vi} from 'vitest';
import type {AssistantTurn, Turn, UserTurn} from '../../core/models/turn.model';
import {type HistoryAnswer, PersistentChatService} from '../../core/services/persistent-chat.service';
import {SearchTargetService} from '../../core/services/search-target.service';
import {AppToastService} from '../../ui/toast';
import {MessageJump} from './message-jump';

/**
 * jsdom has no layout, so the page here is a column: every turn is as high as
 * `heights` says and a word stands at the top of its turn. What a real page
 * does with it is in e2e/legion/open-at-message.spec.ts.
 */
const VIEW = 400;
const WORD = 20;

const user = (id: string, content: string): UserTurn => ({kind: 'user', id, content, timestamp: 0});
const assistant = (id: string, turnNumber: number, content: string, messageId?: string): AssistantTurn => ({
    kind: 'assistant', id, turnNumber, status: 'done', startedAt: 0,
    events: [{kind: 'text', id: `${id}.b0`, messageId, content, status: 'done', startedAt: 0}],
});
const filler = (from: number, to: number): Turn[] =>
    Array.from({length: to - from}, (_, i) => user(`f${from + i}`, 'filler'));

describe('MessageJump', () => {
    let scroller: HTMLElement;
    let heights: Record<string, number>;
    let order: string[];
    let jump: MessageJump;
    let targets: SearchTargetService;
    const chat = {
        threadId: signal<string | null>('t'),
        historyLoaded: signal(false),
        historyAnswer: signal<HistoryAnswer>('loading'),
        turns: signal<Turn[]>([]),
        windowSize: signal(5),
        hasOlderTurns: signal(false),
        showTurn: vi.fn(),
        loadOlderTurns: vi.fn(),
        readStoredMessage: vi.fn(),
    };
    const toast = {info: vi.fn()};
    const view = {
        scroller: () => scroller,
        stopFollowing: vi.fn(), reveal: vi.fn(), placed: vi.fn(), toLatest: vi.fn(),
    };

    const heightOf = (el: Element) => heights[(el as HTMLElement).dataset['turnId'] ?? ''] ?? 100;
    const topOf = (el: Element): number => {
        let top = -scroller.scrollTop;
        for (const turn of scroller.children) {
            if (turn.contains(el)) return top;
            top += heightOf(turn);
        }
        return top;
    };
    const rect = (top: number, height: number) =>
        ({top, height, bottom: top + height, left: 0, right: 50, width: 50}) as DOMRect;

    /** Draw the last `windowSize` turns, as the chat does. */
    function draw(): void {
        scroller.replaceChildren(...chat.turns().slice(-chat.windowSize()).map((turn) => {
            const el = document.createElement('div');
            el.dataset['turnId'] = turn.id;
            if (turn.kind === 'user') {
                el.innerHTML = '<details class="user-text-collapsible"><div class="user-text"></div></details>';
                el.querySelector('.user-text')!.textContent = turn.content;
            } else if (turn.kind === 'assistant') {
                for (const event of turn.events) {
                    const text = document.createElement('div');
                    text.className = 'event-text';
                    text.dataset['eventId'] = event.id;
                    text.textContent = 'content' in event ? event.content : '';
                    el.append(text);
                }
            }
            return el;
        }));
    }
    function paint(turns: Turn[], answer: HistoryAnswer): void {
        chat.turns.set(turns);
        chat.historyAnswer.set(answer);
        chat.historyLoaded.set(true);
        draw();
        settle();
    }
    const settle = () => { TestBed.tick(); TestBed.tick(); };
    const lit = () => scroller.querySelector('.search-target--lit');
    const wordTop = (id: string) => topOf(scroller.querySelector(`[data-turn-id="${id}"]`)!);
    const inTheMiddle = (VIEW - WORD) / 2;
    const send = (type: string, init: object = {}, on: EventTarget = window) =>
        on.dispatchEvent(type === 'keydown'
            ? new KeyboardEvent(type, {bubbles: true, ...init}) : new Event(type, {bubbles: true}));

    beforeEach(() => {
        vi.useFakeTimers();
        scroller = document.createElement('div');
        document.body.append(scroller);
        heights = {};
        order = [];
        let top = 0;
        const max = () => Math.max(0, Array.from(scroller.children).reduce((sum, el) => sum + heightOf(el), 0) - VIEW);
        Object.defineProperties(scroller, {
            clientHeight: {get: () => VIEW},
            scrollHeight: {get: () => max() + VIEW},
            scrollTop: {get: () => Math.min(top, max()), set: (value: number) => { top = Math.max(0, Math.min(value, max())); }},
        });
        scroller.scrollTo = ((options: ScrollToOptions) => {
            order.push('scroll');
            scroller.scrollTop = options.top!;
        }) as never;
        vi.spyOn(Element.prototype, 'getBoundingClientRect').mockImplementation(function (this: Element) {
            return this === scroller ? rect(0, VIEW) : rect(topOf(this), heightOf(this));
        });
        Range.prototype.getClientRects = function (this: Range) {
            return [rect(topOf(this.startContainer.parentElement!), WORD)] as never;
        };

        chat.threadId.set('t');
        chat.historyLoaded.set(false);
        chat.historyAnswer.set('loading');
        chat.turns.set([]);
        chat.windowSize.set(5);
        chat.hasOlderTurns.set(false);
        for (const mock of [toast.info, chat.loadOlderTurns, view.placed, view.toLatest, view.reveal]) mock.mockReset();
        view.stopFollowing.mockReset().mockImplementation(() => order.push('stop'));
        chat.showTurn.mockReset().mockImplementation((index: number) => {
            order.push('widen');
            chat.windowSize.update((n) => Math.max(n, chat.turns().length - index + 10));
            draw();
        });
        chat.readStoredMessage.mockReset();

        TestBed.configureTestingModule({providers: [
            {provide: PersistentChatService, useValue: chat},
            {provide: AppToastService, useValue: toast},
            {provide: TranslocoService, useValue: {translate: (key: string) => key}},
        ]});
        targets = TestBed.inject(SearchTargetService);
        jump = TestBed.runInInjectionContext(() => new MessageJump(view));
    });

    afterEach(() => {
        TestBed.resetTestingModule();
        scroller.remove();
        vi.restoreAllMocks();
        delete (Range.prototype as Partial<Range>).getClientRects;
        vi.useRealTimers();
    });

    const LONG = [...filler(0, 20), user('q', 'where is the Zebra'), assistant('a', 7, 'the zebra is here', 'row'), ...filler(20, 40)];
    function click(messageId = 'row', turnNumber: number | null = 7, words = ['zebra']): void {
        targets.hand({threadId: 't', messageId, turnNumber, words});
        targets.open('t', messageId, turnNumber);
        settle();
    }

    describe('going there', () => {
        it('stops following, widens, then puts the words in the middle', () => {
            click();
            paint(LONG, 'answered');
            expect([...new Set(order)]).toEqual(['stop', 'widen', 'scroll']);
            expect(chat.showTurn).toHaveBeenCalledWith(21);
            expect(wordTop('a')).toBe(inTheMiddle);
            expect(view.placed).toHaveBeenCalled();
            expect(targets.target(), 'the address can be cleaned').toBeNull();
        });

        it('shows the top of the message without words, or when they are not in what is drawn', () => {
            for (const words of [[], ['giraffe']]) {
                click('row', 7, words);
                paint(LONG, 'answered');
                expect(wordTop('a')).toBe(24);
            }
        });

        it('opens what is folded around the words', () => {
            click('q');
            paint(LONG, 'answered');
            expect(scroller.querySelector<HTMLDetailsElement>('[data-turn-id="q"] details')!.open).toBe(true);
            expect(view.reveal).toHaveBeenCalledWith(expect.objectContaining({id: 'q'}));
        });

        it('tints the message for two seconds, and gives it the focus', () => {
            click();
            paint(LONG, 'answered');
            const part = scroller.querySelector('[data-event-id="a.b0"]');
            expect(lit()).toBe(part);
            expect(document.activeElement).toBe(part);
            vi.advanceTimersByTime(1_900);
            expect(lit()).toBe(part);
            vi.advanceTimersByTime(200);
            expect(lit()).toBeNull();
        });

        it('asks for older turns when there is no room above', () => {
            chat.hasOlderTurns.set(true);
            chat.loadOlderTurns.mockImplementation(() => chat.hasOlderTurns.set(false));
            click('a0', 1);
            paint([assistant('a0', 1, 'zebra', 'a0'), ...filler(0, 20)], 'answered');
            expect(chat.loadOlderTurns).toHaveBeenCalledTimes(1);
        });

        it('goes again for the same message', () => {
            click();
            paint(LONG, 'answered');
            send('wheel');
            scroller.scrollTop = 0;
            expect(jump.holds).toBe(false);
            click();
            expect(wordTop('a')).toBe(inTheMiddle);
            expect(lit()).not.toBeNull();
        });

        it('waits for its own session', () => {
            chat.threadId.set('other');
            chat.historyLoaded.set(true);
            chat.historyAnswer.set('answered');
            click();
            expect(toast.info).not.toHaveBeenCalled();
            // The switch: the old answer still stands for a moment.
            chat.threadId.set('t');
            chat.historyLoaded.set(false);
            settle();
            expect(toast.info).not.toHaveBeenCalled();
            paint(LONG, 'answered');
            expect(wordTop('a')).toBe(inTheMiddle);
        });
    });

    describe('a message that is not there', () => {
        const without = LONG.filter((turn) => turn.id !== 'a');

        it('says so only after the server has answered', () => {
            click();
            paint(without, 'loading');
            expect(toast.info).not.toHaveBeenCalled();
            expect(targets.target()).not.toBeNull();
            paint(without, 'answered');
            expect(toast.info).toHaveBeenCalledExactlyOnceWith('chat.messageGone');
            expect(view.stopFollowing, 'it stays at the end').not.toHaveBeenCalled();
            expect(targets.target()).toBeNull();
        });

        it('says nothing when the server was not reached', () => {
            click();
            paint(without, 'loading');
            paint(without, 'failed');
            expect(toast.info).not.toHaveBeenCalled();
            expect(targets.target()).toBeNull();
        });

        it('goes when only the server has it', () => {
            click();
            paint(without, 'loading');
            paint(LONG, 'answered');
            expect(wordTop('a')).toBe(inTheMiddle);
            expect(toast.info).not.toHaveBeenCalled();
        });

        it('goes back to the end when only the cached copy had it', () => {
            click();
            paint(LONG, 'loading');
            expect(wordTop('a')).toBe(inTheMiddle);
            paint(without, 'answered');
            expect(toast.info).toHaveBeenCalledTimes(1);
            expect(view.toLatest).toHaveBeenCalledTimes(1);
        });
    });

    describe('in the session that is already open', () => {
        beforeEach(() => paint(LONG, 'answered'));

        it('asks the server before it calls a message gone', async () => {
            chat.readStoredMessage.mockResolvedValue(null);
            click('unknown', null);
            expect(toast.info).not.toHaveBeenCalled();
            await vi.advanceTimersByTimeAsync(0);
            expect(chat.readStoredMessage).toHaveBeenCalledExactlyOnceWith('t', 'unknown');
            expect(toast.info).toHaveBeenCalledTimes(1);
        });

        it('says nothing when it cannot ask', async () => {
            chat.readStoredMessage.mockResolvedValue('unreachable');
            click('unknown', null);
            await vi.advanceTimersByTimeAsync(0);
            expect(toast.info).not.toHaveBeenCalled();
            expect(targets.target()).toBeNull();
        });

        it('finds text that streamed into this tab by the turn the server names', async () => {
            chat.readStoredMessage.mockResolvedValue({turnNumber: 8});
            paint([...LONG, assistant('8', 8, 'a live zebra'), ...filler(40, 50)], 'answered');
            click('unknown', null);
            await vi.advanceTimersByTimeAsync(0);
            settle();
            expect(wordTop('8')).toBe(inTheMiddle);
            expect(toast.info).not.toHaveBeenCalled();
        });
    });

    describe('staying there', () => {
        beforeEach(() => {
            click();
            paint(LONG, 'loading');
        });

        it('holds the place when something above gets higher', () => {
            heights['f15'] = 350;
            expect(wordTop('a')).not.toBe(inTheMiddle);
            jump.place();
            expect(wordTop('a')).toBe(inTheMiddle);
        });

        it('widens again when the second paint has made the window small', () => {
            chat.showTurn.mockClear();
            chat.windowSize.set(5);
            paint([...LONG], 'answered');
            expect(chat.showTurn).toHaveBeenCalled();
            expect(wordTop('a')).toBe(inTheMiddle);
        });

        it('follows the turn to the id the event log gives it', () => {
            targets.finish();
            click('row', null);
            paint(LONG.map((turn) => turn.id === 'a' ? assistant('7', 7, 'the zebra is here') : turn), 'answered');
            expect(wordTop('7')).toBe(inTheMiddle);
            expect(toast.info).not.toHaveBeenCalled();
        });

        it('owns its own scroll and gives way to another', () => {
            expect(jump.ownsScroll()).toBe(true);
            scroller.scrollTop += 50;
            expect(jump.ownsScroll()).toBe(false);
            expect(jump.holds).toBe(false);
        });

        for (const type of ['wheel', 'touchstart', 'pointerdown', 'keydown']) {
            it(`ends with ${type}`, () => {
                send(type, {key: 'a'});
                heights['f15'] = 350;
                const top = scroller.scrollTop;
                jump.place();
                expect(scroller.scrollTop).toBe(top);
            });
        }

        it('does not end with a modifier or a held key', () => {
            send('keydown', {key: 'Shift'});
            send('keydown', {key: 'Enter', repeat: true});
            expect(jump.holds).toBe(true);
        });

        it('ends when nothing has moved for a while, but not before the server has answered', () => {
            vi.advanceTimersByTime(30_000);
            expect(jump.holds).toBe(true);
            chat.historyAnswer.set('answered');
            settle();
            vi.advanceTimersByTime(20_000);
            expect(jump.holds).toBe(false);
        });

        it('ends with the session', () => {
            chat.threadId.set('other');
            settle();
            expect(jump.holds).toBe(false);
        });
    });

    it('before it is there, only somebody who writes stops it', () => {
        const field = document.createElement('textarea');
        document.body.append(field);
        click();
        send('wheel');
        send('keydown', {key: 'ArrowDown'}, document.body);
        expect(targets.target()).not.toBeNull();
        send('keydown', {key: 'h'}, field);
        field.remove();
        expect(targets.target()).toBeNull();
        paint(LONG, 'answered');
        expect(order).toEqual([]);
    });
});
