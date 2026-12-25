import {beforeEach, describe, expect, it, vi} from 'vitest';
import {readFileSync} from 'node:fs';
import {signal} from '@angular/core';

import {
    canComposeDuringSession,
    canSendMessage,
    clearDraft,
    codeFenceLanguage,
    composeDenyPrefill,
    type ComposerPlaceholderState,
    composerDraftId,
    composerPlaceholderKey,
    countTurnsAfter,
    describeAttachmentRejection,
    draftDefaultsRetryShown,
    draftKey,
    headerSettingsAction,
    headerSettingsIconOnly,
    LANDING_DRAFT_ID,
    moveLandingDraft,
    sendButtonTitleKey,
    formatTurnTime,
    extractClipboardFiles,
    filterRewindCandidates,
    formatPermissionArgs,
    permissionApproveKey,
    permissionNoteKey,
    permissionTitleKey,
    formatRewindStamp,
    HEADER_FOLD_HYSTERESIS_PX,
    HEADER_LEFT_RESERVE_PX,
    withoutDictation,
    isNearBottom,
    formatQueueWait,
    queueWaitTier,
    queuedNotice,
    QUEUE_BUSY_AFTER_MS,
    QUEUE_ELAPSED_AFTER_MS,
    isRewindCommand,
    isStartupBannerVisible,
    loadDraft,
    NEAR_BOTTOM_PX,
    pinTarget,
    pickCodeServerUrlToOpen,
    sshWorkspaceReachable,
    pickCurrentStartupStep,
    pickRewindCandidates,
    pickRunningCommandCards,
    pickWorkspaceOfferCard,
    PersistentChatComponent,
    readingWidthToCss,
    reconnectRetryingKey,
    saveDraft,
    shouldFoldHeaderActions,
    shouldPin,
    shouldSendOnEnter,
    shouldShowReconnectBanner,
    textSizeToCss,
    uploadStageAnnounceKey,
    uploadStageFor,
    uploadStageKey,
} from './persistent-chat.component';
import {cloudReviewBannerVisible} from './cloud-review-banner/cloud-review-banner.component';
import {AssistantTurn, Turn, UserTurn} from '../../core/models/turn.model';
import de from '../../../assets/i18n/de-DE.json';
import en from '../../../assets/i18n/en.json';

/**
 * Build a minimal DataTransferItem stand-in. The real DataTransferItemList
 * isn't constructible in jsdom, so we hand-roll the `.kind` / `.getAsFile()`
 * surface the helper reads. A `string` kind returns null from getAsFile, like
 * the browser does.
 */
function clipItem(kind: 'file' | 'string', file: File | null): DataTransferItem {
    return {
        kind,
        type: file?.type ?? 'text/plain',
        getAsFile: () => file,
    } as unknown as DataTransferItem;
}

function itemList(items: DataTransferItem[]): DataTransferItemList {
    // Array.from() in the helper only needs index access + length.
    return items as unknown as DataTransferItemList;
}

/**
 * These cover the three decisions behind the "always-on chat + startup
 * banner" behaviour. The template wiring (banner placement, composer
 * enablement) is exercised by Playwright in the dev-cluster verification —
 * see automations-page.component.spec.ts for the same split.
 */

describe('isStartupBannerVisible', () => {
    it('shows the banner while starting once at least one turn exists', () => {
        expect(isStartupBannerVisible(true, 1)).toBe(true);
        expect(isStartupBannerVisible(true, 5)).toBe(true);
    });

    it('hides the banner on the empty screen — the centered card covers that', () => {
        // Mutually exclusive with the @empty centered startup card, so the
        // card never floats over the message list (the old .resume overlay bug).
        expect(isStartupBannerVisible(true, 0)).toBe(false);
    });

    it('hides the banner once the session is no longer starting', () => {
        expect(isStartupBannerVisible(false, 3)).toBe(false);
        expect(isStartupBannerVisible(false, 0)).toBe(false);
    });
});

describe('shouldShowReconnectBanner', () => {
    it('offers manual recovery for a ready created thread with a closed journal', () => {
        expect(shouldShowReconnectBanner('connecting', 'created', true, 1, 0)).toBe(true);
        expect(shouldShowReconnectBanner('error', 'active', true, 1, 0)).toBe(true);
    });

    it('keeps End and startup controls separate', () => {
        expect(shouldShowReconnectBanner('disconnected', 'ended', true, 1, 3)).toBe(false);
        expect(shouldShowReconnectBanner('connecting', 'created', false, 1, 0)).toBe(false);
        expect(shouldShowReconnectBanner('connected', 'active', true, 1, 3)).toBe(false);
        expect(shouldShowReconnectBanner('error', 'active', true, 0, 3)).toBe(false);
        expect(shouldShowReconnectBanner('disconnected', 'active', true, 0, 3)).toBe(true);
    });
});

describe('reconnectRetryingKey', () => {
    // The live run read "Retrying… (attempt 1 of -1)": the session stream
    // retries without a limit and the banner printed the -1 sentinel.
    const render = (dict: {chat: {disconnected: Record<string, string>}}, key: string) =>
        dict.chat.disconnected[key.split('.').pop()!]
            .replace('{{attempt}}', '3')
            .replace('{{max}}', '-1');

    it('names no limit when the retry loop has none', () => {
        const key = reconnectRetryingKey(-1);
        expect(key).toBe('chat.disconnected.retryingUnbounded');
        expect(render(en, key)).toBe('Retrying… (attempt 3)');
        expect(render(de, key)).toBe('Erneuter Versuch… (Versuch 3)');
        expect(render(en, key)).not.toContain('-1');
    });

    it('keeps "attempt N of M" for a real limit', () => {
        expect(reconnectRetryingKey(8)).toBe('chat.disconnected.retrying');
        expect(reconnectRetryingKey(0)).toBe('chat.disconnected.retryingUnbounded');
    });
});

describe('queueWaitTier', () => {
    it('is fresh under the 10 s attention limit', () => {
        expect(queueWaitTier(0)).toBe('fresh');
        expect(queueWaitTier(QUEUE_BUSY_AFTER_MS - 1)).toBe('fresh');
    });

    it('escalates to busy at 10 s and long at 60 s', () => {
        expect(queueWaitTier(QUEUE_BUSY_AFTER_MS)).toBe('busy');
        expect(queueWaitTier(QUEUE_ELAPSED_AFTER_MS - 1)).toBe('busy');
        expect(queueWaitTier(QUEUE_ELAPSED_AFTER_MS)).toBe('long');
        expect(queueWaitTier(10 * 60_000)).toBe('long');
    });
});

describe('queuedNotice', () => {
    it('shows the unavailable line instead of busy when the queue reports pool_stalled', () => {
        for (const tier of ['fresh', 'busy', 'long'] as const) {
            expect(queuedNotice(tier, true)).toBe('unavailable');
        }
    });

    it('keeps today\'s tiers when the pool is not stalled', () => {
        expect(queuedNotice('fresh', false)).toBeNull();
        expect(queuedNotice('busy', false)).toBe('busy');
        expect(queuedNotice('long', false)).toBe('busy');
    });

    it('says the workspace is coming back instead of busy while it wakes, and a stalled pool still wins', () => {
        expect(queuedNotice('fresh', false, true)).toBeNull();
        expect(queuedNotice('busy', false, true)).toBe('waking');
        expect(queuedNotice('long', false, true)).toBe('waking');
        expect(queuedNotice('busy', true, true)).toBe('unavailable');
        expect(queuedNotice('busy', false, false)).toBe('busy');
    });
});

describe('formatQueueWait', () => {
    it('renders m:ss and clamps negatives', () => {
        expect(formatQueueWait(0)).toBe('0:00');
        expect(formatQueueWait(83_400)).toBe('1:23');
        expect(formatQueueWait(-5)).toBe('0:00');
        expect(formatQueueWait(3_599_000)).toBe('59:59');
    });
});

describe('canComposeDuringSession', () => {
    it('allows composing while the session is starting, even before the SSE opens', () => {
        // Pre-SSE "Creating thread" window: not connected yet, but the user
        // can type and the message is queued + auto-sent on session.state.
        expect(canComposeDuringSession(false, true)).toBe(true);
    });

    it('allows composing once connected', () => {
        expect(canComposeDuringSession(true, false)).toBe(true);
    });

    it('blocks composing when neither connected nor starting (mid-session reconnect)', () => {
        // markSessionReady() only flushes the pending queue once, so we must
        // NOT let a message be queued during a reconnect — it would never send.
        expect(canComposeDuringSession(false, false)).toBe(false);
    });

    it('allows composing in the landing draft, before any thread exists', () => {
        // Instant landing (knowledge-base/knowledge/features/instant_landing_session.md): the
        // first send creates the session; typing must be possible at t=0.
        expect(canComposeDuringSession(false, false, true)).toBe(true);
    });

    it('allows composing on an ended session so a draft can be written first', () => {
        // The box used to go dead the moment a session idled out, stranding a
        // half-typed message the user could read but not edit. Composing is
        // free; only SENDING resumes (and reserves an agent pod + workspace).
        expect(canComposeDuringSession(false, false, false, true)).toBe(true);
    });

    it('keeps the composer open across a send-triggered resume', () => {
        // isStartingSession is false while threadStatus is still 'ended', and
        // the send flips threadStatus before connect() runs — without the
        // isResuming term the box would disable itself mid-send and re-enable
        // a moment later.
        expect(canComposeDuringSession(false, false, false, false, true)).toBe(true);
    });

    it('still blocks a mid-session reconnect once the extra states are false', () => {
        // Guard against the new params quietly turning the reconnect gate off.
        expect(canComposeDuringSession(false, false, false, false, false)).toBe(false);
    });

    it('closes the composer on a live session whose unit is parked', () => {
        // Input into a parked unit is recorded but never claimed until a Retry
        // or an operator unpark revives it: an open box only swallowed it.
        expect(canComposeDuringSession(true, false, false, false, false, true)).toBe(false);
        expect(canComposeDuringSession(false, true, false, false, false, true)).toBe(false);
        expect(canComposeDuringSession(true, false, false, false, false, false)).toBe(true);
    });

    it('leaves an ended or resuming session open despite a parked block', () => {
        // End and suspension settle the unit (the End funnel closes a parked
        // one to done), so the block is stale there and sending still resumes;
        // mid-resume /connection is about to re-derive it.
        expect(canComposeDuringSession(false, false, false, true, false, true)).toBe(true);
        expect(canComposeDuringSession(false, false, false, false, true, true)).toBe(true);
    });
});

describe('canSendMessage', () => {
    // Regression guard: this used to be a computed() over the plain inputText
    // field, so typing never invalidated it and the send button stayed
    // disabled on an idle session (Enter still worked). Now a pure function
    // the component re-evaluates per change-detection pass.
    it('enables send once there is non-whitespace text', () => {
        expect(canSendMessage(true, 'hello', 0)).toBe(true);
    });

    it('stays disabled for empty or whitespace-only text without attachments', () => {
        expect(canSendMessage(true, '', 0)).toBe(false);
        expect(canSendMessage(true, '   \n', 0)).toBe(false);
    });

    it('enables send for attachments alone (voice note, photo)', () => {
        expect(canSendMessage(true, '', 2)).toBe(true);
    });

    it('never sends while composing is blocked, regardless of content', () => {
        expect(canSendMessage(false, 'hello', 1)).toBe(false);
    });
});

describe('uploadStageKey', () => {
    it('reports per-file progress while files remain', () => {
        expect(uploadStageKey({done: 1, total: 3, allDone: false})).toBe('chat.upload.stage');
    });

    it('switches to sending once every file has landed', () => {
        expect(uploadStageKey({done: 3, total: 3, allDone: true})).toBe('chat.upload.sending');
    });

    it('reports nothing for an item with no files', () => {
        expect(uploadStageKey(null)).toBeNull();
    });

    it('takes the percentage variant once the fraction is known', () => {
        expect(uploadStageKey({done: 1, total: 3, allDone: false, percent: 34})).toBe(
            'chat.upload.stagePercent',
        );
    });

    it('falls back to the plain line when the fraction is unknowable', () => {
        // A file uploading with no computable body length. "Uploading 1 of 3 —
        // 0%" would be a lie about bytes that are moving.
        expect(uploadStageKey({done: 1, total: 3, allDone: false, percent: null})).toBe(
            'chat.upload.stage',
        );
    });

    it('still says Sending once the bytes are in, percentage or not', () => {
        // The label changes; the indicator does not. It sits where the upload
        // left it and never fills — the accepted send removes the bubble.
        expect(uploadStageKey({done: 3, total: 3, allDone: true, percent: 90})).toBe(
            'chat.upload.sending',
        );
    });
});

describe('uploadStageAnnounceKey', () => {
    it('strips the percentage for the polite live region', () => {
        // The visible label updates ~4×/s; a live region re-reading
        // "34%… 36%… 39%" is unusable. The announced string changes only when
        // a file lands or the phase flips.
        expect(uploadStageAnnounceKey('chat.upload.stagePercent')).toBe('chat.upload.stage');
    });

    it('leaves every other line alone', () => {
        expect(uploadStageAnnounceKey('chat.upload.sending')).toBe('chat.upload.sending');
        expect(uploadStageAnnounceKey('chat.upload.waitingOn')).toBe('chat.upload.waitingOn');
    });
});

describe('uploadStageFor', () => {
    // Fix round 1: _flushOutbox only ever processes outbox()[0], so a
    // non-head item's own files sit at 'queued' the whole time it waits —
    // showing them would read "Uploading 0 of n…" for work that hasn't
    // started. The honest line names what's actually blocking it: the head's
    // in-flight file.

    it('names the head\'s blocking file for a non-head item that has its own attachments', () => {
        // The item's own summary (2 files, neither started) must be ignored
        // entirely — it is not waiting on itself.
        const ownSummary = {done: 0, total: 2, allDone: false};
        expect(uploadStageFor(false, ownSummary, 'big.mp4')).toEqual({
            key: 'chat.upload.waitingOn',
            params: {name: 'big.mp4'},
        });
    });

    it('names the head\'s blocking file for a non-head item with no attachments of its own', () => {
        // The commonest case: a plain text message queued behind a big
        // upload. No own summary at all, but still not swallowed silently.
        expect(uploadStageFor(false, null, 'big.mp4')).toEqual({
            key: 'chat.upload.waitingOn',
            params: {name: 'big.mp4'},
        });
    });

    it('falls back to no stage line when the head itself has no files to name', () => {
        // A plain text send at the head of the queue — nothing honest to
        // report, so the bubble falls back to its plain queued treatment
        // rather than inventing a filename.
        expect(uploadStageFor(false, null, null)).toBeNull();
    });

    it('leaves the head\'s own upload-progress label unchanged', () => {
        // Regression guard for the new isHead branch: even with a
        // (nonsensical, since the head can't be blocked on itself)
        // headBlockingFileName argument present, the head's own summary
        // alone must drive the label — exactly uploadStageKey's behaviour.
        const ownSummary = {done: 1, total: 3, allDone: false};
        expect(uploadStageFor(true, ownSummary, 'ignored.pdf')).toEqual({
            key: 'chat.upload.stage',
            params: {done: 1, total: 3},
        });
    });

    it('interpolates the percentage into the head\'s label when it is known', () => {
        expect(uploadStageFor(true, {done: 1, total: 3, allDone: false, percent: 34}, null)).toEqual({
            key: 'chat.upload.stagePercent',
            params: {done: 1, total: 3, percent: 34},
        });
    });

    it('omits the percent param entirely when the fraction is unknowable', () => {
        // Not `percent: 0` — a param that is present but meaningless is how a
        // future template starts rendering "0%" for a file that is moving.
        expect(uploadStageFor(true, {done: 1, total: 3, allDone: false, percent: null}, null)).toEqual({
            key: 'chat.upload.stage',
            params: {done: 1, total: 3},
        });
    });

    it('never puts a percentage on a non-head item — one indicator per send', () => {
        // The bytes belong to the head. A percentage here would be a second
        // reading of the same upload on a different bubble.
        expect(
            uploadStageFor(false, {done: 0, total: 2, allDone: false, percent: 12}, 'big.mp4'),
        ).toEqual({key: 'chat.upload.waitingOn', params: {name: 'big.mp4'}});
    });
});

describe('withoutDictation', () => {
    it('hides dictation recordings and keeps every other attachment', () => {
        const pdf = {id: 'a', name: 'a.pdf'};
        const voice = {id: 'v', name: 'voice.webm', dictation: true};
        expect(withoutDictation([pdf, voice])).toEqual([pdf]);
    });

    it('treats a missing list as empty', () => {
        expect(withoutDictation(undefined)).toEqual([]);
    });
});

describe('shouldSendOnEnter', () => {
    it('sends on plain Enter with a physical keyboard', () => {
        expect(shouldSendOnEnter(false, false)).toBe(true);
    });

    it('inserts a newline on Shift+Enter with a physical keyboard', () => {
        expect(shouldSendOnEnter(true, false)).toBe(false);
    });

    it('inserts a newline on Enter on touch devices (send button sends)', () => {
        expect(shouldSendOnEnter(false, true)).toBe(false);
        expect(shouldSendOnEnter(true, true)).toBe(false);
    });
});

describe('pickCurrentStartupStep', () => {
    const steps = [
        {key: 'creating', state: 'done' as const, elapsedMs: 3200},
        {key: 'provisioning', state: 'done' as const, elapsedMs: 6100},
        {key: 'booting', state: 'active' as const, elapsedMs: 17000},
        {key: 'connecting', state: 'todo' as const, elapsedMs: null},
    ];

    it('returns the active step', () => {
        expect(pickCurrentStartupStep(steps)?.key).toBe('booting');
    });

    it('falls back to the last step when none is active', () => {
        const allDone = steps.map((s) => ({...s, state: 'done' as const}));
        expect(pickCurrentStartupStep(allDone)?.key).toBe('connecting');
    });

    it('returns null for an empty list', () => {
        expect(pickCurrentStartupStep([])).toBeNull();
    });
});

describe('pickRunningCommandCards', () => {
    const rt = {id: 'tc1', tool: 'run_command', args: {command: 'sleep 99'}};
    const runningTurn = (...ids: string[]): AssistantTurn => ({
        kind: 'assistant',
        id: 't1',
        status: 'streaming',
        startedAt: 0,
        events: ids.map((id) => ({
            kind: 'tool_call' as const,
            id,
            tool: 'run_command',
            args: {},
            status: 'running' as const,
            startedAt: 0,
        })),
    });

    it('returns nothing when nothing is running', () => {
        expect(pickRunningCommandCards([], [])).toEqual([]);
    });

    it('surfaces the running tool when it is not yet in any turn (cold reattach mid-turn)', () => {
        // Cold reload mid-turn: REST history lacks the in-flight turn, so the
        // only signal is the welcome frame's running_tool — show the card.
        expect(pickRunningCommandCards([rt], [])).toEqual([rt]);
    });

    it('suppresses the card when the tool call is already in a visible turn (warm reconnect)', () => {
        // Warm reconnect: the turn (with its own tool card) is still on screen,
        // so the standalone card would double-render — suppress it.
        expect(pickRunningCommandCards([rt], [runningTurn('tc1')])).toEqual([]);
    });

    it('shows one card per in-flight call of a parallel batch, minus the ones on screen', () => {
        // A subagent fan-out blocks on several calls at once. The single-valued
        // snapshot showed one child of N after a cold reload.
        const a = {id: 'd1', tool: 'delegate_agent', args: {}};
        const b = {id: 'd2', tool: 'delegate_agent', args: {}};
        const c = {id: 'd3', tool: 'delegate_agent', args: {}};
        expect(pickRunningCommandCards([a, b, c], [])).toEqual([a, b, c]);
        expect(pickRunningCommandCards([a, b, c], [runningTurn('d2')])).toEqual([a, c]);
    });
});

/**
 * The batch approval card's per-row argument text. This is the
 * safety-load-bearing piece: "Approve all" runs every call shown, including
 * a destructive shell command, so formatPermissionArgs must never truncate
 * — a truncated arg is a hidden arg. See persistent-chat.component.scss
 * (.permission-args / .permission-list) for how a long result stays fully
 * in the DOM (wrap + scroll) instead of being clipped.
 *
 * What this does NOT cover: that the template's @for actually emits one
 * <li> per pendingPermissions() entry, and that the card's "Approve all" /
 * "Stop" buttons are bound to chat.approveAll() / chat.stop(). The
 * component is never mounted in a spec (see test-setup.ts) — that
 * template-wiring question is checked by code review and by
 * strictTemplates (chat.approveAll / chat.stop must exist and be
 * callable), not by a unit test here. That pendingPermissions() itself
 * carries every entry, not just the first, is proven independently in
 * persistent-chat.service.spec.ts.
 */
/**
 * The approval card is shared by batch turns and ordinary single-gate turns.
 * With one pending call, "Approve all" / "run 1 tool(s)" reads as though
 * something is hidden behind the button — so the copy switches to the
 * singular form. Pure key-pickers so they stay testable: the component is
 * never mounted in a spec (viewChild.required + afterNextRender throw NG0951
 * under this runner).
 */
describe('permissionTitleKey', () => {
    it('uses the singular title for exactly one pending call', () => {
        expect(permissionTitleKey(1)).toBe('chat.permission.singleTitle');
    });

    it('uses the counted batch title for more than one', () => {
        expect(permissionTitleKey(2)).toBe('chat.permission.batchTitle');
        expect(permissionTitleKey(4)).toBe('chat.permission.batchTitle');
    });
});

describe('permissionApproveKey', () => {
    it('says "Approve" for exactly one pending call, not "Approve all"', () => {
        expect(permissionApproveKey(1)).toBe('chat.permission.approve');
    });

    it('says "Approve all" once there is a batch to approve', () => {
        expect(permissionApproveKey(2)).toBe('chat.permission.approveAll');
        expect(permissionApproveKey(4)).toBe('chat.permission.approveAll');
    });
});

describe('permissionNoteKey', () => {
    it('warns that an approved subagent runs unattended', () => {
        expect(permissionNoteKey('delegate_agent')).toBe('chat.permission.childRunsUnattended');
        expect(permissionNoteKey('message_agent')).toBe('chat.permission.childRunsUnattended');
    });

    it('adds nothing for any other tool', () => {
        expect(permissionNoteKey('write_file')).toBeNull();
        expect(permissionNoteKey('run_command')).toBeNull();
    });
});

describe('formatPermissionArgs', () => {
    it('renders a single string arg as "key: value"', () => {
        expect(formatPermissionArgs({file_path: 'src/app.ts'})).toBe('file_path: src/app.ts');
    });

    it('JSON-stringifies non-string values', () => {
        expect(formatPermissionArgs({count: 3, force: true})).toBe('count: 3, force: true');
    });

    it('joins multiple keys with ", " in insertion order', () => {
        expect(formatPermissionArgs({a: '1', b: '2', c: '3'})).toBe('a: 1, b: 2, c: 3');
    });

    it('returns an empty string when there are no args', () => {
        expect(formatPermissionArgs({})).toBe('');
        expect(formatPermissionArgs(undefined)).toBe('');
        expect(formatPermissionArgs(null)).toBe('');
    });

    it('never truncates — a destructive suffix past 120 chars still reaches the DOM', () => {
        // Regression pin for the CRITICAL finding: an earlier version sliced
        // every value to 120 chars in TypeScript, before the template ever
        // saw it, so "rm -rf /important-data" silently vanished behind an
        // ellipsis with no way to recover it. One click on "Approve all"
        // would have run it, unseen.
        const command = 'echo start && ' + 'a'.repeat(400) + ' && rm -rf /important-data';
        const result = formatPermissionArgs({command});
        expect(result).toContain('rm -rf /important-data');
        expect(result).toBe(`command: ${command}`);
        expect(result).not.toContain('…');
    });

    it('keeps every entry independent across a multi-call batch, not just the first', () => {
        // This is what each row in the @for loop calls; proves it has no
        // shared state and produces correct, distinct text for every
        // pending call in a batch, not only entry 0.
        const perms = [
            {command: 'echo one'},
            {command: 'echo two'},
            {command: 'rm -rf /tmp/scratch'},
        ];
        expect(perms.map((p) => formatPermissionArgs(p))).toEqual([
            'command: echo one',
            'command: echo two',
            'command: rm -rf /tmp/scratch',
        ]);
    });
});

/**
 * approveAndAutoAccept() approves the batch once, and switches to
 * auto_accept only after every approval has been answered. Switching first
 * let the agent's next gate retire the cards auto_accept runs freely, so the
 * approvals still in flight for them answered 409 ("already decided").
 * Invoked via .call() against a bare `{chat}` stand-in rather than a
 * constructed component — the class is never mounted in specs (see
 * test-setup.ts), but this method only ever touches `this.chat`, so no other
 * constructor/DI surface is needed to exercise the real, shipped method.
 */
describe('approveAndAutoAccept', () => {
    it('approves once, then switches the mode after the approvals answered', async () => {
        const calls: string[] = [];
        let answer: () => void = () => undefined;
        const chat = {
            setMode: vi.fn((mode: string) => calls.push(`setMode:${mode}`)),
            approveAll: vi.fn(() => {
                calls.push('approveAll');
                return new Promise<void>((resolve) => (answer = resolve));
            }),
        };
        const host = {chat} as unknown as PersistentChatComponent;
        const done = PersistentChatComponent.prototype.approveAndAutoAccept.call(host);
        await Promise.resolve();
        // The mode must not reach the agent while an approval is in flight.
        expect(calls).toEqual(['approveAll']);
        answer();
        await done;
        expect(calls).toEqual(['approveAll', 'setMode:auto_accept']);
        expect(chat.approveAll).toHaveBeenCalledTimes(1);
    });
});

/**
 * F3: the rail (SessionListService) has its own copy of the thread list and
 * only refreshes it on NavigationEnd — a rename is an in-place mutation with
 * no navigation, so nothing else ever tells the rail about it. Same .call()
 * convention as approveAndAutoAccept above: onRenameSession only ever
 * touches this.chat, this.sessionList, this.toast and this.errors.
 */
describe('onRenameSession', () => {
    function makeHost(renameThread: () => Promise<void>) {
        const renameLocal = vi.fn();
        const danger = vi.fn();
        const host = {
            chat: {renameThread},
            sessionList: {renameLocal},
            toast: {danger},
            errors: {translate: (_e: unknown, fallback?: string) => fallback},
        } as unknown as PersistentChatComponent;
        return {host, renameLocal, danger};
    }

    it('patches the rail copy of the thread after a successful rename', async () => {
        const {host, renameLocal} = makeHost(() => Promise.resolve());

        await PersistentChatComponent.prototype.onRenameSession.call(host, 'thread-1', 'New title');

        expect(renameLocal).toHaveBeenCalledWith('thread-1', 'New title');
    });

    it('leaves the rail untouched and toasts when the rename PATCH fails', async () => {
        const {host, renameLocal, danger} = makeHost(() => Promise.reject(new Error('boom')));

        await PersistentChatComponent.prototype.onRenameSession.call(host, 'thread-1', 'New title');

        expect(renameLocal).not.toHaveBeenCalled();
        expect(danger).toHaveBeenCalledWith('errors.sessions.renameFailed');
    });
});

/**
 * R1 follow-up: the header End (disconnectAndLeave) leaves for /sessions only
 * when the End request is finished with. A declined stateless force prompt
 * (`kept`: the session is still running) and a retryable fence (`retryable`:
 * cleanup has not finished; End is the retry) keep the user on the session.
 * Same .call() convention as onRenameSession above.
 */
describe('disconnectAndLeave', () => {
    function makeHost(endSession: () => Promise<unknown>) {
        const isDisconnecting = signal(false);
        const navigate = vi.fn().mockResolvedValue(true);
        const danger = vi.fn();
        const warning = vi.fn();
        const host = {
            isDisconnecting,
            chat: {
                endSession: vi.fn(endSession),
                cloudUploadsLost: signal<unknown[]>([]),
            },
            router: {navigate},
            toast: {danger, warning},
            errors: {translate: (_e: unknown, fallback?: string) => fallback},
            transloco: {translate: (key: string) => key},
        } as unknown as PersistentChatComponent;
        return {host, isDisconnecting, navigate, danger, warning};
    }

    it('stays on a stateless session whose End the user declined, with no toast', async () => {
        const {host, isDisconnecting, navigate, danger, warning} = makeHost(() =>
            Promise.resolve('kept'),
        );

        await PersistentChatComponent.prototype.disconnectAndLeave.call(host);

        expect(navigate).not.toHaveBeenCalled();
        expect(danger).not.toHaveBeenCalled();
        expect(warning).not.toHaveBeenCalled();
        expect(isDisconnecting()).toBe(false);
    });

    it('stays and warns when End met a retryable fence, keeping End usable', async () => {
        const {host, isDisconnecting, navigate, danger, warning} = makeHost(() =>
            Promise.resolve('retryable'),
        );

        await PersistentChatComponent.prototype.disconnectAndLeave.call(host);

        expect(warning).toHaveBeenCalledWith('errors.sessions.endRetryable');
        expect(danger).not.toHaveBeenCalled();
        expect(navigate).not.toHaveBeenCalled();
        expect(isDisconnecting()).toBe(false);
    });

    it('says why an End has not begun, in the words of the API', async () => {
        const message = 'The session was not ended: it could not be checked whose disk its VM runs on.';
        const {host, isDisconnecting, navigate, danger, warning} = makeHost(() =>
            Promise.reject({status: 503, error: {detail: {code: 'vm_check_failed', message}}}),
        );

        await PersistentChatComponent.prototype.disconnectAndLeave.call(host);

        expect(warning).toHaveBeenCalledExactlyOnceWith(message);
        expect(danger).not.toHaveBeenCalled();
        expect(navigate).not.toHaveBeenCalled();
        expect(isDisconnecting()).toBe(false);
    });

    it('leaves after an accepted End', async () => {
        const done = makeHost(() => Promise.resolve('done'));
        await PersistentChatComponent.prototype.disconnectAndLeave.call(done.host);
        expect(done.navigate).toHaveBeenCalledWith(['/sessions']);
        expect(done.danger).not.toHaveBeenCalled();
        expect(done.warning).not.toHaveBeenCalled();

    });

    it('names the files a forced End went on without', async () => {
        const {host, warning, navigate} = makeHost(() => Promise.resolve('done'));
        host.chat.cloudUploadsLost.set([{folder: 'docs', count: 1, files: ['a.txt']}]);
        await PersistentChatComponent.prototype.disconnectAndLeave.call(host);
        expect(warning).toHaveBeenCalledWith('sessions.uploads.lost', {duration: 0});
        expect(navigate).toHaveBeenCalledWith(['/sessions']);
    });

    it('says where the home folder still has files of a detached folder', async () => {
        const {host, warning} = makeHost(() => Promise.resolve('done'));
        host.chat.cloudUploadsLost.set([
            {folder: 'docs', count: 1, files: ['a.txt'], keptIn: '~/unsent-cloud-files/docs-1'},
        ]);
        await PersistentChatComponent.prototype.disconnectAndLeave.call(host);
        expect(warning).toHaveBeenCalledWith('sessions.uploads.lost. sessions.uploads.keptIn', {duration: 0});
    });

    it.each([0, 409, 503, 500])('keeps failed End visible and retryable for HTTP %s', async (status) => {
        const failed = makeHost(() => Promise.reject({status}));
        await PersistentChatComponent.prototype.disconnectAndLeave.call(failed.host);
        expect(failed.danger).toHaveBeenCalledWith('errors.sessions.endFailed');
        expect(failed.warning).not.toHaveBeenCalled();
        expect(failed.navigate).not.toHaveBeenCalled();
        expect(failed.isDisconnecting()).toBe(false);
        failed.host.chat.endSession = vi.fn().mockResolvedValue('done');
        await PersistentChatComponent.prototype.disconnectAndLeave.call(failed.host);
        expect(failed.navigate).toHaveBeenCalledWith(['/sessions']);
    });
});

describe('pickCodeServerUrlToOpen', () => {
    // The pre-flight-then-open wiring (HTTP through the auth interceptor,
    // window.open, idle-session 401 → re-login) is exercised by Playwright on
    // the dev cluster; here we cover the pure open/skip decision.
    it('returns the code-server URL when the workspace is active', () => {
        expect(
            pickCodeServerUrlToOpen({status: 'active', code_server_url: 'https://api/x/proxy/'}),
        ).toBe('https://api/x/proxy/');
    });

    it('returns null when the status is not active (e.g. restoring)', () => {
        expect(
            pickCodeServerUrlToOpen({status: 'restoring', code_server_url: 'https://api/x/proxy/'}),
        ).toBeNull();
    });

    it('returns null when active but no URL is present', () => {
        expect(pickCodeServerUrlToOpen({status: 'active'})).toBeNull();
    });

    it('returns null when the pre-flight fetch yielded null (swallowed 401 → interceptor re-login)', () => {
        // getThreadIdeStatus swallows a 401 to null *after* the auth interceptor
        // has kicked off re-login; the button must not open a tab in that case.
        expect(pickCodeServerUrlToOpen(null)).toBeNull();
    });
});

describe('sshWorkspaceReachable', () => {
    it('offers SSH wake for a suspended VM and hides unsupported VM access', () => {
        expect(sshWorkspaceReachable({status: 'ready', code_server_url: null}, {state: 'suspended'})).toBe(true);
        expect(sshWorkspaceReachable({status: 'active', code_server_url: 'https://api/x/proxy/'}, {state: 'unsupported'})).toBe(false);
    });
    // The SSH button used to render off capabilities.sshGateway() alone, so it
    // appeared on sessions whose workspace SSH cannot reach (a virtual-tier
    // session answers `srw: this session has no workspace yet`). The gate is
    // the same signal the IDE button uses: does this session have a
    // container-backed workspace right now?
    it('is reachable when the workspace is active', () => {
        expect(sshWorkspaceReachable({status: 'active', code_server_url: 'https://api/x/proxy/'})).toBe(true);
    });

    it('is reachable while the workspace is restoring', () => {
        expect(sshWorkspaceReachable({status: 'restoring', code_server_url: null})).toBe(true);
    });

    it('is reachable when the IDE is withheld but the workspace exists (typed refusal code)', () => {
        // contain_ide_status_for only downgrades payloads that were about to
        // advertise a code-server URL — i.e. the pod is ready. SSH is exactly
        // the working fallback there (ide_credential_key_unconfigured,
        // ide_remote_transport_unavailable).
        expect(
            sshWorkspaceReachable({
                status: 'unavailable',
                code_server_url: null,
                code: 'ide_remote_transport_unavailable',
            }),
        ).toBe(true);
    });

    it('is NOT reachable on a plain unavailable (no container-backed workspace)', () => {
        expect(sshWorkspaceReachable({status: 'unavailable', code_server_url: null})).toBe(false);
    });

    it('is NOT reachable before the first IDE-status poll lands', () => {
        expect(sshWorkspaceReachable(null)).toBe(false);
    });
});

describe('extractClipboardFiles', () => {
    // The (paste) wiring (preventDefault on file pastes, createFilePreviews →
    // addAttachments) is exercised by Playwright on the dev cluster; here we
    // cover the pure clipboard-items → File[] decision.
    const NOW = 1700000000000;

    it('returns [] for a plain-text paste so the default textarea paste runs', () => {
        const items = itemList([clipItem('string', null), clipItem('string', null)]);
        expect(extractClipboardFiles(items, NOW)).toEqual([]);
    });

    it('returns [] for null/undefined clipboard items', () => {
        expect(extractClipboardFiles(null, NOW)).toEqual([]);
        expect(extractClipboardFiles(undefined, NOW)).toEqual([]);
    });

    it('keeps a named file item verbatim', () => {
        const f = new File(['x'], 'report.pdf', {type: 'application/pdf'});
        const out = extractClipboardFiles(itemList([clipItem('file', f)]), NOW);
        expect(out).toHaveLength(1);
        expect(out[0]).toBe(f); // same File instance — no needless re-wrap
        expect(out[0].name).toBe('report.pdf');
    });

    it('synthesizes a stable name + extension for a nameless clipboard blob (screenshot paste)', () => {
        const blob = new File([new Uint8Array([1, 2, 3])], '', {type: 'image/png'});
        const out = extractClipboardFiles(itemList([clipItem('file', blob)]), NOW);
        expect(out).toHaveLength(1);
        expect(out[0].name).toBe(`pasted-${NOW}-0.png`);
        expect(out[0].type).toBe('image/png');
    });

    it('drops the string items and keeps only the file when a paste carries both', () => {
        // Copying an image from a webpage yields an image/png file item AND a
        // text/html string item — we want only the image.
        const img = new File(['x'], 'image.png', {type: 'image/png'});
        const out = extractClipboardFiles(
            itemList([clipItem('string', null), clipItem('file', img)]),
            NOW,
        );
        expect(out).toEqual([img]);
    });

    it('gives each nameless blob a collision-free index in a multi-image paste', () => {
        const a = new File(['a'], '', {type: 'image/png'});
        const b = new File(['b'], '', {type: 'image/jpeg'});
        const out = extractClipboardFiles(itemList([clipItem('file', a), clipItem('file', b)]), NOW);
        expect(out.map((f) => f.name)).toEqual([`pasted-${NOW}-0.png`, `pasted-${NOW}-1.jpeg`]);
    });

    it('falls back to a .bin extension when the blob has no MIME type', () => {
        const blob = new File(['x'], '', {type: ''});
        const out = extractClipboardFiles(itemList([clipItem('file', blob)]), NOW);
        expect(out[0].name).toBe(`pasted-${NOW}-0.bin`);
    });
});

describe('describeAttachmentRejection', () => {
    // The wiring (calling this from onFilesSelected/onPaste/onDrop/the camera
    // path and pushing the result into chat.attachmentError) is exercised by
    // Playwright on the dev cluster; here we cover the pure decision of which
    // key + params to show.

    it('returns null when nothing was rejected', () => {
        expect(describeAttachmentRejection([])).toBeNull();
    });

    it('reports an oversize file with its name interpolated', () => {
        expect(describeAttachmentRejection([{name: 'huge.pdf', reason: 'size'}])).toEqual({
            key: 'chat.upload.tooLarge',
            params: {name: 'huge.pdf'},
        });
    });

    it('reports a count rejection with no filename (generic cap message)', () => {
        expect(describeAttachmentRejection([{name: 'f20.txt', reason: 'count'}])).toEqual({
            key: 'chat.upload.tooManyFiles',
        });
    });

    it('prefers the size reason when a selection trips both at once', () => {
        const rejected = [
            {name: 'a.txt', reason: 'count' as const},
            {name: 'huge.pdf', reason: 'size' as const},
            {name: 'b.txt', reason: 'count' as const},
        ];
        expect(describeAttachmentRejection(rejected)).toEqual({
            key: 'chat.upload.tooLarge',
            params: {name: 'huge.pdf'},
        });
    });
});

/**
 * Scroll-pin geometry. These are pure on purpose: jsdom has no layout engine, so
 * every geometry read there returns 0 and the pin cannot be tested through the
 * DOM at all — hence the decisions are extracted and tested here.
 *
 * What this does NOT cover: that the ResizeObserver is actually wired to both
 * targets, and that a height change re-pins. The component is never mounted in a
 * spec, and jsdom couldn't answer either question anyway. Those are browser
 * checks — see §"Verification plan" in
 * knowledge-base/knowledge/issues/cockpit_session_scroll_pin_misses_late_height_changes.md.
 */
describe('isNearBottom', () => {
    // scrollHeight 1000, clientHeight 400 → bottom is scrollTop 600.
    it('counts exactly-at-bottom as following', () => {
        expect(isNearBottom(600, 1000, 400)).toBe(true);
    });

    it('counts within the 80px threshold as following', () => {
        expect(isNearBottom(521, 1000, 400)).toBe(true); // 79px away
    });

    it('treats the threshold as exclusive — exactly 80px away is not following', () => {
        expect(isNearBottom(520, 1000, 400)).toBe(false); // 80px away
        expect(isNearBottom(521, 1000, 400)).toBe(true); // 79px away
    });

    it('is not following when scrolled well up', () => {
        expect(isNearBottom(0, 1000, 400)).toBe(false);
    });

    it('counts a list shorter than the viewport as following', () => {
        // Nothing to scroll: scrollHeight <= clientHeight, so we are at the bottom.
        expect(isNearBottom(0, 300, 400)).toBe(true);
    });

    it('honours a caller-supplied threshold', () => {
        expect(isNearBottom(500, 1000, 400, 200)).toBe(true); // 100px away
        expect(isNearBottom(500, 1000, 400, 50)).toBe(false);
    });

    it('defaults to the documented 80px band', () => {
        expect(NEAR_BOTTOM_PX).toBe(80);
    });
});

describe('pinTarget', () => {
    it('returns scrollHeight - clientHeight, NOT scrollHeight', () => {
        // The whole bug: scrollHeight is not a valid scrollTop. Browsers clamp
        // it, so it appears to work — but you write X and read back Y, and
        // onMessagesScroll then recomputes autoScroll from the clamped value.
        expect(pinTarget(1000, 400)).toBe(600);
        expect(pinTarget(1000, 400)).not.toBe(1000);
    });

    it('clamps to 0 when the content is shorter than the viewport', () => {
        // Would otherwise be a negative scrollTop.
        expect(pinTarget(300, 400)).toBe(0);
    });

    it('round-trips: pinning then measuring reports as at-bottom', () => {
        // The invariant that ties the two helpers together — a pin must leave
        // onMessagesScroll computing autoScroll = true, or the pin fights itself.
        const scrollHeight = 1000;
        const clientHeight = 400;
        const top = pinTarget(scrollHeight, clientHeight);
        expect(isNearBottom(top, scrollHeight, clientHeight)).toBe(true);
    });
});

/**
 * Header fold. Pure for the same reason as the scroll pin: jsdom has no layout,
 * so `clientWidth`/`offsetWidth` are all 0 there and the decision cannot be
 * observed through the DOM. What this does NOT cover: that the ResizeObserver
 * is wired to BOTH the header and the action row (observing only the header
 * misses the IDE button appearing), and that the reserve is tuned to the real
 * chrome. Those are browser checks — drag the canvas gutter.
 */
describe('shouldFoldHeaderActions', () => {
    const R = HEADER_LEFT_RESERVE_PX;
    const H = HEADER_FOLD_HYSTERESIS_PX;

    it('keeps the row inline while the title still has its reserve', () => {
        // 1200px header, 420px of buttons → 780 left for a 380 reserve.
        expect(shouldFoldHeaderActions(1200, 420, false)).toBe(false);
    });

    it('folds once the actions would eat into the title reserve', () => {
        // The reported bug: a 2560px desktop hands this header 700px because the
        // canvas owns the rest. Pre-fix the row just ran off the pane edge.
        expect(shouldFoldHeaderActions(700, 420, false)).toBe(true);
    });

    it('treats the reserve as exclusive — exactly filling it still fits', () => {
        expect(shouldFoldHeaderActions(R + 420, 420, false)).toBe(false);
        expect(shouldFoldHeaderActions(R + 420 - 1, 420, false)).toBe(true);
    });

    it('demands slack before unfolding, so a slow drag cannot flip-flop', () => {
        const exactly = R + 420;
        // Unfolding at the same width it folded at is the flicker: fits →
        // unfold → the row reappears → overflows → fold → repeat.
        expect(shouldFoldHeaderActions(exactly, 420, true)).toBe(true);
        expect(shouldFoldHeaderActions(exactly + H, 420, true)).toBe(false);
    });

    it('scales with the action row, not with a device breakpoint', () => {
        // A lite session (no Files/Git/IDE) keeps its buttons far longer than a
        // workspace-backed one at the same pane width — which a media query,
        // and the viewport check this replaced, could never express.
        expect(shouldFoldHeaderActions(700, 160, false)).toBe(false);
        expect(shouldFoldHeaderActions(700, 420, false)).toBe(true);
    });

    it('folds a pane too narrow for the reserve alone, whatever the row costs', () => {
        expect(shouldFoldHeaderActions(300, 0, false)).toBe(true);
    });
});

describe('shouldPin', () => {
    it('pins while the user is following the bottom', () => {
        expect(shouldPin(true, false)).toBe(true);
    });

    it('never pins once the user has scrolled away', () => {
        expect(shouldPin(false, false)).toBe(false);
    });

    it('never pins while restoring position after a prepend', () => {
        // loadOlderHistory parks the viewport mid-list on purpose; a pin there
        // would yank the user to the bottom of the history they just opened.
        expect(shouldPin(true, true)).toBe(false);
        expect(shouldPin(false, true)).toBe(false);
    });
});

describe('codeFenceLanguage', () => {
    it('keeps the characters language names use', () => {
        expect(codeFenceLanguage('language-python')).toBe('python');
        expect(codeFenceLanguage('hljs language-c++')).toBe('c++');
        expect(codeFenceLanguage('language-c#')).toBe('c#');
        expect(codeFenceLanguage('language-objective-c')).toBe('objective-c');
        expect(codeFenceLanguage('language-foo_bar.v2')).toBe('foo_bar.v2');
    });

    it('drops every other character from a model-written info string', () => {
        expect(codeFenceLanguage('language-<img/src=x/onerror=alert(1)>')).toBe(
            'imgsrcxonerroralert1',
        );
        expect(codeFenceLanguage('language-"><b>x</b>')).toBe('bxb');
    });

    it('caps the label and is empty without a language class', () => {
        expect(codeFenceLanguage(`language-${'a'.repeat(100)}`)).toHaveLength(32);
        expect(codeFenceLanguage('xlanguage-python')).toBe('');
        expect(codeFenceLanguage('hljs')).toBe('');
        expect(codeFenceLanguage(null)).toBe('');
        expect(codeFenceLanguage(undefined)).toBe('');
    });
});

describe('collapseCodeBlocks', () => {
    /**
     * Run the private pass over a container holding one tall code block. jsdom
     * has no layout, so the block's scrollHeight is faked past the 200px fold.
     */
    function collapse(codeClass: string, expandHint = 'Click to expand'): HTMLElement {
        const container = document.createElement('div');
        const body = document.createElement('div');
        body.className = 'message-body';
        const pre = document.createElement('pre');
        const code = document.createElement('code');
        code.setAttribute('class', codeClass);
        code.textContent = 'print(1)';
        pre.appendChild(code);
        Object.defineProperty(pre, 'scrollHeight', {value: 500});
        body.appendChild(pre);
        container.appendChild(body);

        const host = {
            messagesContainer: {nativeElement: container},
            transloco: {translate: () => expandHint},
        };
        (
            PersistentChatComponent.prototype as unknown as {
                collapseCodeBlocks(this: typeof host): void;
            }
        ).collapseCodeBlocks.call(host);
        return container;
    }

    it('sets a hostile fence language as text, with no injected element', () => {
        const container = collapse('language-<img/src=x/onerror=alert(1)>');

        const summary = container.querySelector('details.code-collapse > summary')!;
        expect(summary).not.toBeNull();
        expect(summary.querySelector('img')).toBeNull();
        expect(Array.from(summary.children).map((c) => c.className)).toEqual([
            'code-collapse-icon',
            'code-collapse-label',
            'code-collapse-hint',
        ]);
        for (const span of Array.from(summary.children)) {
            expect(span.children).toHaveLength(0);
        }
        expect(summary.querySelector('.code-collapse-label')!.textContent).toBe(
            'imgsrcxonerroralert1',
        );
        // The whole wrapper holds only what the pass built plus the original block.
        expect(
            Array.from(container.querySelectorAll('details *')).map((e) => e.tagName),
        ).toEqual(['SUMMARY', 'SPAN', 'SPAN', 'SPAN', 'PRE', 'CODE']);
    });

    it('sets the expand hint as text too', () => {
        const container = collapse('language-ts', '<b>expand</b>');
        const hint = container.querySelector('.code-collapse-hint')!;
        expect(hint.textContent).toBe('<b>expand</b>');
        expect(hint.querySelector('b')).toBeNull();
        expect(container.querySelector('.code-collapse-label')!.textContent).toBe('ts');
    });

    it('labels a block without a usable language as code', () => {
        const container = collapse('language-<>');
        expect(container.querySelector('.code-collapse-label')!.textContent).toBe('code');
    });
});

describe('readingWidthToCss', () => {
    it('maps comfortable → the 700px reading column', () => {
        expect(readingWidthToCss('comfortable')).toBe('700px');
    });

    it('maps wide → 900px', () => {
        expect(readingWidthToCss('wide')).toBe('900px');
    });

    it('maps full → none (no cap = full-bleed)', () => {
        expect(readingWidthToCss('full')).toBe('none');
    });
});

describe('textSizeToCss', () => {
    it('maps small → 13px', () => {
        expect(textSizeToCss('small')).toBe('13px');
    });

    it('maps medium → the 15px default', () => {
        expect(textSizeToCss('medium')).toBe('15px');
    });

    it('maps large → 17px', () => {
        expect(textSizeToCss('large')).toBe('17px');
    });
});

describe('cloudReviewBannerVisible', () => {
    // Protected cloud mode: the pending-review call to action. Note what is
    // NOT in the predicate — connection state. The review API serves ended
    // threads, so gating this on isConnected() (as the old status-bar badge
    // was) is what hid a genuine pending diff from its owner (PC-25).
    it('shows when the thread is protected and something is staged', () => {
        expect(cloudReviewBannerVisible(true, 3)).toBe(true);
    });

    it('hides when the thread is not protected, even with a nonzero count', () => {
        // Guards against a stale count signal surviving a thread switch away
        // from a protected session.
        expect(cloudReviewBannerVisible(false, 3)).toBe(false);
    });

    it('hides when protected but nothing is staged yet', () => {
        expect(cloudReviewBannerVisible(true, 0)).toBe(false);
    });

    it('hides when neither protected nor staged', () => {
        expect(cloudReviewBannerVisible(false, 0)).toBe(false);
    });
});

/**
 * Composer draft persistence — the un-loseable net for the case where the BFF
 * session genuinely expires and the auth interceptor does a full-page reload.
 * sessionStorage is real under jsdom; clear it between cases.
 */
describe('draft persistence', () => {
    const tid = 'thread-abc';

    beforeEach(() => {
        sessionStorage.clear();
    });

    it('keys a draft under the cockpit:draft: prefix', () => {
        expect(draftKey(tid)).toBe('cockpit:draft:thread-abc');
    });

    it('round-trips a saved draft', () => {
        saveDraft(tid, 'half-written message');
        expect(loadDraft(tid)).toBe('half-written message');
    });

    it('returns empty string for an unknown thread', () => {
        expect(loadDraft('never-saved')).toBe('');
    });

    it('clears a saved draft', () => {
        saveDraft(tid, 'to be cleared');
        clearDraft(tid);
        expect(loadDraft(tid)).toBe('');
    });

    it('isolates drafts by thread id', () => {
        saveDraft('thread-a', 'message A');
        saveDraft('thread-b', 'message B');
        expect(loadDraft('thread-a')).toBe('message A');
        expect(loadDraft('thread-b')).toBe('message B');
    });

    it('removes the key when the text is empty or whitespace', () => {
        saveDraft(tid, 'something');
        saveDraft(tid, '   ');
        expect(loadDraft(tid)).toBe('');
        expect(sessionStorage.getItem(draftKey(tid))).toBeNull();
    });

    it('is a no-op for a null thread id', () => {
        expect(() => saveDraft(null, 'x')).not.toThrow();
        expect(loadDraft(null)).toBe('');
        expect(() => clearDraft(null)).not.toThrow();
    });
});

/**
 * The New chat screen's typed text (legion_view § The header and the input):
 * kept in one fixed slot while it is the landing's draft, moved to the session
 * that Settings → Create makes, restored there by the composer's restore effect.
 */
describe("the landing's composer text", () => {
    beforeEach(() => {
        sessionStorage.clear();
    });

    it("lives under the same scheme as a thread's: cockpit:draft:landing", () => {
        expect(draftKey(LANDING_DRAFT_ID)).toBe('cockpit:draft:landing');
    });

    it.each([
        // thread id, on the landing route, a draft session → the slot
        ['thread-1', true, true, 'thread-1'],
        ['thread-1', false, false, 'thread-1'],
        [null, true, true, 'landing'],
        // A session page mounted while the service is still the landing's
        // draft (its own connect is one read away): never the landing's text.
        [null, false, true, null],
        // The landing between its first send and the new thread's id.
        [null, true, false, null],
        [null, false, false, null],
    ] as const)('composerDraftId(%s, landing route %s, draft %s) is %s', (threadId, landing, draft, slot) => {
        expect(composerDraftId(threadId, landing, draft)).toBe(slot);
    });

    it('round-trips: typed on /, moved by Create to the new session, restored from its slot', () => {
        saveDraft(composerDraftId(null, true, true), 'Plan the migration');
        expect(sessionStorage.getItem('cockpit:draft:landing')).toBe('Plan the migration');

        moveLandingDraft('thread-new');

        expect(loadDraft(composerDraftId('thread-new', false, false))).toBe('Plan the migration');
        expect(sessionStorage.getItem('cockpit:draft:landing')).toBeNull();
    });

    it("moves nothing when the landing has no text, and never empties a session's own", () => {
        saveDraft('thread-new', 'already here');
        moveLandingDraft('thread-new');
        expect(loadDraft('thread-new')).toBe('already here');
    });
});

describe("the header's Settings button", () => {
    it.each([
        // draft, connected → what it does
        [true, false, 'advanced'],
        [true, true, 'advanced'],
        [false, true, 'pane'],
        // Starting, ended, suspended: hidden, as the chips and the menu were.
        [false, false, null],
    ] as const)('draft %s, connected %s: %s', (draft, connected, action) => {
        expect(headerSettingsAction(draft, connected)).toBe(action);
    });

    it.each([
        // draft, phone, measured overflow → icon alone.
        // A new session's header has room: the phone alone does not fold it.
        [true, true, false, false],
        [true, false, false, false],
        [true, true, true, true],
        [true, false, true, true],
        // A live one folds like the Files buttons (headerCompact).
        [false, true, false, true],
        [false, false, true, true],
        [false, false, false, false],
    ] as const)('draft %s, phone %s, overflow %s: icon only %s', (draft, mobile, overflow, iconOnly) => {
        expect(headerSettingsIconOnly(draft, mobile, overflow)).toBe(iconOnly);
    });
});

describe('composerPlaceholderKey', () => {
    const live: ComposerPlaceholderState = {
        draft: false, mobile: false, reconnecting: false, resuming: false, threadStatus: 'active',
        parked: false, parkedOverUnknownResults: false, parkedRetryable: false, starting: false,
        connected: true, interrupting: false, streaming: false, awaitingTurn: false,
    };
    const draft: ComposerPlaceholderState = {...live, draft: true, connected: false, threadStatus: null};

    it.each([
        ['a new session on a desktop', draft, 'chat.input.draft'],
        ['a new session on a phone', {...draft, mobile: true}, 'chat.input.draftMobile'],
        ['an idle live session', live, 'chat.input.default'],
        ['an idle live session on a phone', {...live, mobile: true}, 'chat.input.defaultMobile'],
        ['a reconnect', {...live, reconnecting: true}, 'chat.input.reconnecting'],
        ['a resume', {...live, resuming: true}, 'chat.input.resuming'],
        ['an ending session', {...live, threadStatus: 'ending'}, 'chat.input.ending'],
        ['an ended session', {...live, connected: false, threadStatus: 'ended'}, 'chat.input.endedSendResumes'],
        ['a suspended session', {...live, connected: false, threadStatus: 'suspended'}, 'chat.input.suspendedSendResumes'],
        ['a retryable park', {...live, parked: true, parkedRetryable: true}, 'chat.input.parked'],
        ['a blocked park', {...live, parked: true}, 'chat.input.parkedBlocked'],
        ['a park over unknown results', {...live, parked: true, parkedOverUnknownResults: true}, 'chat.input.parkedDecide'],
        ['a starting session', {...live, connected: false, starting: true}, 'chat.input.sessionStarting'],
        ['a disconnected session', {...live, connected: false}, 'chat.input.connect'],
        ['a stop on its way', {...live, streaming: true, interrupting: true}, 'chat.input.stopping'],
        ['a running turn', {...live, streaming: true}, 'chat.input.working'],
        ['a send waiting for an agent', {...live, awaitingTurn: true}, 'chat.input.queued'],
    ] as const)('%s: %s', (_name, state, key) => {
        expect(composerPlaceholderKey(state)).toBe(key);
    });

    it('explains the first send and points to local help before session commands are available', () => {
        expect(en.chat.input.draft).toContain('start a session');
        for (const {chat} of [en, de]) {
            expect(chat.input.draft).not.toContain('Enter');
            expect(chat.input.draft).toContain('/help');
            expect(chat.input.draftMobile).toContain('/help');
            expect(chat.input.draftMobile.length).toBeLessThan(chat.input.draft.length);
            expect(chat.input.default).toContain('/');
            expect(chat.input.defaultMobile).toContain('/');
        }
        expect((en.chat.draft as Record<string, string>)['subtitle']).toBeUndefined();
        expect((en.chat.draft as Record<string, string>)['advanced']).toBeUndefined();
    });
});

describe('the defaults load on a new session', () => {
    it.each([
        // streaming, a draft's defaults loading → Send's tooltip
        [false, false, 'chat.composer.send'],
        [false, true, 'chat.draft.defaultsLoading'],
        [true, false, 'chat.composer.stop'],
    ] as const)('streaming %s, loading %s: %s', (streaming, loading, key) => {
        expect(sendButtonTitleKey(streaming, loading)).toBe(key);
    });

    it("names the wait in Send's tooltip", () => {
        expect(en.chat.draft.defaultsLoading).toBe('Loading your session defaults…');
        expect(de.chat.draft.defaultsLoading).toBeTruthy();
    });

    it.each([
        // draft, failed, outbox → the line with Retry
        [true, true, 0, true],
        // Loading or loaded: nothing to say.
        [true, false, 0, false],
        // A refused start's recovery card keeps its own control.
        [true, true, 1, false],
        // A live session has no draft defaults.
        [false, true, 0, false],
    ] as const)('draft %s, failed %s, outbox %s: line %s', (draft, failed, outbox, shown) => {
        expect(draftDefaultsRetryShown(draft, failed, outbox)).toBe(shown);
    });
});

describe('pickWorkspaceOfferCard', () => {
    const offer = {tier: 'sandbox', reason: 'need to run pytest'};

    it('surfaces a live offer when nothing is provisioning', () => {
        expect(pickWorkspaceOfferCard(offer, null, false)).toEqual({
            state: 'offer',
            tier: 'sandbox',
            reason: 'need to run pytest',
        });
    });

    it('surfaces provisioning when there is no offer', () => {
        expect(pickWorkspaceOfferCard(null, {tier: 'sandbox'}, false)).toEqual({
            state: 'provisioning',
            tier: 'sandbox',
            elapsed: undefined,
            willContinue: false,
        });
    });

    it('lets provisioning win over a still-live offer', () => {
        // The two states must never render at once, whatever the clearing order.
        expect(pickWorkspaceOfferCard(offer, {tier: 'sandbox'}, false)).toMatchObject({
            state: 'provisioning',
        });
    });

    it('returns null when there is neither', () => {
        expect(pickWorkspaceOfferCard(null, null, false)).toBeNull();
    });

    it('passes elapsed through when the tier reports it', () => {
        expect(pickWorkspaceOfferCard(null, {tier: 'vm', elapsed: 120}, false)).toMatchObject({
            elapsed: 120,
        });
    });

    it('leaves elapsed undefined on the sandbox path, which emits no heartbeats', () => {
        expect(pickWorkspaceOfferCard(null, {tier: 'sandbox'}, true)).toMatchObject({
            elapsed: undefined,
        });
    });

    it('passes willContinue through so the two accept buttons differ visually', () => {
        expect(pickWorkspaceOfferCard(null, {tier: 'sandbox'}, true)).toMatchObject({
            willContinue: true,
        });
    });
});

describe('composeDenyPrefill', () => {
    const starter = "Don't upgrade the workspace — ";

    it('prefills the starter into an empty composer', () => {
        expect(composeDenyPrefill('', starter)).toBe(starter);
    });

    it('prefills the starter over whitespace-only text', () => {
        expect(composeDenyPrefill('   \n ', starter)).toBe(starter);
    });

    it('never clobbers what the user already typed', () => {
        expect(composeDenyPrefill('half a thought', starter)).toBe('half a thought');
    });
});

describe('isRewindCommand', () => {
    it('matches the bare command, any casing', () => {
        expect(isRewindCommand('/rewind')).toBe(true);
        expect(isRewindCommand('/REWIND')).toBe(true);
    });

    it('ignores trailing arguments — the picker decides the target', () => {
        expect(isRewindCommand('/rewind to the banana one')).toBe(true);
    });

    it('never matches other commands, prefixed text, or plain chat', () => {
        expect(isRewindCommand('/rewindx')).toBe(false);
        expect(isRewindCommand('/undo')).toBe(false);
        expect(isRewindCommand('rewind')).toBe(false);
        expect(isRewindCommand('please /rewind')).toBe(false);
        expect(isRewindCommand('')).toBe(false);
    });
});

describe('pickRewindCandidates', () => {
    const user = (id: string, historical = true): UserTurn =>
        ({kind: 'user', id, content: `msg ${id}`, timestamp: 0, historical});
    const assistant = (id: string): Turn =>
        ({kind: 'assistant', id, events: [], status: 'complete', startedAt: 0, historical: true} as Turn);

    it('lists only historical user turns, newest first', () => {
        const turns: Turn[] = [user('u1'), assistant('a1'), user('u2'), assistant('a2')];
        expect(pickRewindCandidates(turns, new Set()).map((t) => t.id)).toEqual(['u2', 'u1']);
    });

    it('excludes optimistic bubbles the server has not persisted yet', () => {
        const turns: Turn[] = [user('u1'), user('u2', false)];
        expect(pickRewindCandidates(turns, new Set()).map((t) => t.id)).toEqual(['u1']);
    });

    it('excludes turns still queued in the send outbox', () => {
        const turns: Turn[] = [user('u1'), user('u2')];
        expect(pickRewindCandidates(turns, new Set(['u2'])).map((t) => t.id)).toEqual(['u1']);
    });

    it('returns empty for an empty transcript', () => {
        expect(pickRewindCandidates([], new Set())).toEqual([]);
    });
});

describe('filterRewindCandidates', () => {
    const turn = (id: string, content: string): UserTurn =>
        ({kind: 'user', id, content, timestamp: 0, historical: true});
    const all = [turn('u1', 'Fix the login bug'), turn('u2', 'write STORY.txt'), turn('u3', 'deploy it')];

    it('keeps everything on an empty or whitespace query', () => {
        expect(filterRewindCandidates(all, '')).toEqual(all);
        expect(filterRewindCandidates(all, '   ')).toEqual(all);
    });

    it('matches substrings case-insensitively', () => {
        expect(filterRewindCandidates(all, 'story').map((t) => t.id)).toEqual(['u2']);
        expect(filterRewindCandidates(all, 'THE LOGIN').map((t) => t.id)).toEqual(['u1']);
    });

    it('returns empty when nothing matches', () => {
        expect(filterRewindCandidates(all, 'zebra')).toEqual([]);
    });
});

describe('formatRewindStamp', () => {
    const at = (y: number, mo: number, d: number, h: number, mi: number) =>
        new Date(y, mo, d, h, mi).getTime();

    it('stays time-only for a same-day message', () => {
        expect(formatRewindStamp(at(2026, 7, 8, 19, 8), at(2026, 7, 8, 22, 0), 'en', 'Yesterday')).toBe('19:08');
    });

    it('labels yesterday with the localized word', () => {
        expect(formatRewindStamp(at(2026, 7, 7, 19, 8), at(2026, 7, 8, 22, 0), 'en', 'Yesterday')).toBe('Yesterday 19:08');
    });

    it('handles yesterday across a month boundary', () => {
        expect(formatRewindStamp(at(2026, 6, 31, 9, 0), at(2026, 7, 1, 12, 0), 'en', 'Yesterday')).toBe('Yesterday 09:00');
    });

    it('handles yesterday across a year boundary', () => {
        expect(formatRewindStamp(at(2025, 11, 31, 10, 0), at(2026, 0, 1, 9, 0), 'en', 'Yesterday')).toBe('Yesterday 10:00');
    });

    it('shows a short date without the year within the same year', () => {
        const s = formatRewindStamp(at(2026, 0, 15, 9, 30), at(2026, 7, 8, 12, 0), 'en', 'Yesterday');
        expect(s).toContain('Jan');
        expect(s).toContain('09:30');
        expect(s).not.toContain('2026');
    });

    it('adds the year once it differs', () => {
        const s = formatRewindStamp(at(2025, 10, 3, 14, 5), at(2026, 7, 8, 12, 0), 'en', 'Yesterday');
        expect(s).toContain('2025');
        expect(s).toContain('14:05');
    });
});

describe('countTurnsAfter', () => {
    const user = (id: string): Turn => ({kind: 'user', id, content: '', timestamp: 0, historical: true});
    const assistant = (id: string): Turn =>
        ({kind: 'assistant', id, events: [], status: 'complete', startedAt: 0} as Turn);
    const system = (id: string): Turn => ({kind: 'system', id} as unknown as Turn);

    it('counts user and assistant turns after the target, skipping system lines', () => {
        const turns = [user('u1'), assistant('a1'), system('s1'), user('u2'), assistant('a2')];
        expect(countTurnsAfter(turns, 'u1')).toBe(3);
    });

    it('returns 0 when the target is the last turn', () => {
        expect(countTurnsAfter([user('u1'), user('u2')], 'u2')).toBe(0);
    });

    it('returns -1 when the target is not in the loaded window', () => {
        expect(countTurnsAfter([user('u1')], 'nope')).toBe(-1);
    });
});

describe('the landing beside a refused start\'s recovery card', () => {
    // The chat cannot be mounted in a spec, so this pins its template: the
    // draft landing and the recovery card can both render, and the landing is
    // told about the card by the same condition, so its legion never takes
    // the card's room (chat-empty-state/landing.ts, landingCentre).
    const source = readFileSync('src/app/views/persistent-chat/persistent-chat.component.ts', 'utf8');
    const element = (variant: string) =>
        source.match(new RegExp(`<app-chat-empty-state\\s+variant="${variant}"[\\s\\S]*?/>`))?.[0] ?? '';

    it('tells the draft landing when the recovery card is there', () => {
        expect(source).toContain('@if (chat.isDraftSession() && chat.outbox().length > 0) {');
        expect(element('recovery')).not.toBe('');
        expect(element('draft')).toContain('[recovering]="chat.outbox().length > 0"');
    });

    it('never tells the ready landing: a session that exists shows its sends as turns', () => {
        expect(element('ready')).not.toContain('[recovering]');
    });
});

describe('focusComposerOnLanding', () => {
    // The landing's decision is pure (chat-empty-state/landing.ts); this pins
    // the wiring: the media query, the active element, the composer.
    function host() {
        const textarea = document.createElement('textarea');
        document.body.appendChild(textarea);
        return {textarea, ctx: {inputEl: {nativeElement: textarea}}};
    }

    function pointer(fine: boolean): void {
        vi.stubGlobal('matchMedia', (query: string) => ({matches: query === '(pointer: fine)' ? fine : false}));
    }

    beforeEach(() => {
        vi.unstubAllGlobals();
        (document.activeElement as HTMLElement | null)?.blur?.();
        document.body.replaceChildren();
    });

    it('gives the composer the focus on a fine pointer when nothing holds it', () => {
        pointer(true);
        const {textarea, ctx} = host();
        PersistentChatComponent.prototype.focusComposerOnLanding.call(ctx);
        expect(document.activeElement).toBe(textarea);
    });

    it('leaves the focus alone on a phone, whose keyboard would fold the legion away', () => {
        pointer(false);
        const {ctx} = host();
        PersistentChatComponent.prototype.focusComposerOnLanding.call(ctx);
        expect(document.activeElement).toBe(document.body);
    });

    it('takes it from the rail link that opened the landing', () => {
        pointer(true);
        const {textarea, ctx} = host();
        const newChat = document.createElement('a');
        newChat.href = '/';
        document.body.appendChild(newChat);
        newChat.focus();
        PersistentChatComponent.prototype.focusComposerOnLanding.call(ctx);
        expect(document.activeElement).toBe(textarea);
    });

    it('does not take the focus from a field someone is typing in', () => {
        pointer(true);
        const {ctx} = host();
        const filter = document.createElement('input');
        document.body.appendChild(filter);
        filter.focus();
        PersistentChatComponent.prototype.focusComposerOnLanding.call(ctx);
        expect(document.activeElement).toBe(filter);
    });
});


describe('turn time', () => {
    it('uses the full elapsed duration and localized units', () => {
        expect(formatTurnTime(-10)).toBe('0s');
        expect(formatTurnTime(59999)).toBe('59s');
        expect(formatTurnTime(60000)).toBe('1m 00s');
        expect(formatTurnTime(215000)).toBe('3m 35s');
        expect(formatTurnTime(3600000)).toBe('1h 00m');
        expect(formatTurnTime(215000, true)).toBe('3 Min. 35 Sek.');
    });
});
