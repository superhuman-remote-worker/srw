import { HttpClient } from '@angular/common/http';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { defer, of, Subject, throwError } from 'rxjs';
import {
  resolveFollowUp, SessionSubmission, SubmissionCheckpoint, SubmissionPage,
} from '../models/session-submission.model';
import { IndexedDbService } from './indexed-db.service';
import { SessionSubmissions } from './session-submissions';
import { historyToTurns } from './persistent-chat.service';
import { projectSubmissions } from './submission-history';

const item = (overrides: Partial<SessionSubmission> = {}): SessionSubmission => ({
  id: 'one', request_id: 'request-one', action: 'queue', version: 1, ordinal: 1, state: 'waiting',
  content: 'review', created_at: '2026-12-01T10:00:00Z', updated_at: '2026-12-01T10:00:00Z',
  turn_id: 1, conversation_revision: 0, message_id: null, activation_id: 'turn-one',
  ...overrides,
});

const page = (items: SessionSubmission[], overrides: Partial<SubmissionPage> = {}): SubmissionPage => ({
  cursor: 1, reset: true, conversation_revision: 0, items, queue_enabled: true, can_queue: true, can_steer: true,
  activation_id: 'turn-one', turn_id: 1, steer_enabled: true, ...overrides,
});

const open: SessionSubmissions[] = [];
afterEach(() => {
  open.splice(0).forEach(client => client.detach());
  vi.useRealTimers();
});

function fixture() {
  let revision = 0;
  let cacheRow: SubmissionCheckpoint | undefined;
  const cache = {
    getSubmissions: vi.fn(async (key: string) => cacheRow?.key === key ? cacheRow : undefined),
    saveSubmissions: vi.fn(async (snapshot: SubmissionCheckpoint) => { cacheRow = snapshot; }),
    clearSubmissions: vi.fn(async () => {cacheRow = undefined;}),
  };
  const http = {
    get: vi.fn().mockReturnValue(of(page([item()]))),
    post: vi.fn(), patch: vi.fn(), delete: vi.fn(),
  };
  const reconcile = vi.fn();
  const refreshRevision = vi.fn((next: number) => {revision = next;});
  const client = new SessionSubmissions(
    http as unknown as HttpClient, cache as unknown as IndexedDbService,
    () => revision, refreshRevision, reconcile,
  );
  open.push(client);
  return {client, cache, http, reconcile, refreshRevision};
}

describe('Enter while a session is working', () => {
  it.each([
    ['model_default', 'steer', 'steer'], ['model_default', 'queue', 'queue'],
    ['steer', 'steer', 'steer'], ['steer', 'queue', 'steer'],
    ['queue', 'steer', 'queue'], ['queue', 'queue', 'queue'],
    [undefined, undefined, 'queue'],
  ] as const)('resolves %s for %s to %s', (preference, recommendation, expected) => {
    expect(resolveFollowUp(preference, recommendation)).toBe(expected);
  });
});

describe('durable session follow-ups', () => {
  it('never falls through during bootstrap or a transient error, while older deployments can use legacy Send', async () => {
    const {client, http} = fixture();
    const res = new Subject<SubmissionPage>();
    http.get.mockReturnValueOnce(res);
    const first = client.attach('thread', 'owner');
    expect(client.stagesQueue()).toBe(true);
    expect(client.intent('queue', 7)).toBeNull();
    await vi.waitFor(() => expect(res.observed).toBe(true));
    res.error({status: 503});
    await first;
    expect(client.stagesQueue()).toBe(true);
    http.get.mockReturnValueOnce(throwError(() => ({status: 404})));
    await client.refresh();
    expect(client.stagesQueue()).toBe(false);
    http.get.mockReturnValueOnce(of(page([], {queue_enabled: false, steer_enabled: false, can_queue: false})));
    await client.attach('off', 'owner');
    expect(client.stagesQueue()).toBe(false);
  });

  it('repairs a missed change and removal from the committed cursor on reload', async () => {
    const {client, http, cache} = fixture();
    await client.attach('thread', 'owner');
    const second = item({id: 'two', ordinal: 2, request_id: 'request-two'});
    http.get.mockReturnValueOnce(of(page([second, item({version: 2, content: 'edited'})],
      {cursor: 3, reset: false})));
    await client.refresh();
    expect(http.get.mock.calls[1][1].params).toEqual({after: 1});
    expect(client.queued().map(i => i.content)).toEqual(['edited', 'review']);
    http.get.mockReturnValueOnce(of(page([item({version: 3, state: 'removed'})],
      {cursor: 4, reset: false})));
    await client.attach('thread', 'owner');
    expect(http.get.mock.calls[2][1].params).toEqual({after: 3});
    expect(client.queued().map(i => i.id)).toEqual(['two']);
    expect(cache.saveSubmissions.mock.calls.at(-1)?.[0].items[0].content).toBe('');
    await client.attach('thread', 'another-user');
    expect(http.get.mock.calls[3][1].params).toEqual({});
  });

  it('does not expose cached data before access is confirmed or after a refusal', async () => {
    const {client, http, cache} = fixture();
    await client.attach('a', 'owner');
    const old = new Subject<SubmissionPage>();
    http.get.mockReturnValueOnce(old);
    const earlier = client.refresh();
    http.get.mockReturnValueOnce(throwError(() => ({status: 403})));
    await client.attach('b', 'owner');
    expect(cache.clearSubmissions).toHaveBeenCalledOnce();
    old.next(page([item({content: 'private'})]));
    await earlier;
    expect(client.items()).toEqual([]);
  });

  it('recovers a failed cache write from the last committed checkpoint and resets on rewind', async () => {
    const {client, http, cache, refreshRevision} = fixture();
    await client.attach('thread', 'owner');
    cache.saveSubmissions.mockRejectedValueOnce(new Error('aborted'));
    http.get.mockReturnValueOnce(of(page([item({version: 2})], {cursor: 2, reset: false})));
    await client.refresh();
    http.get.mockReturnValueOnce(of(page([], {cursor: 3, conversation_revision: 1})));
    await client.refresh();
    expect(http.get.mock.calls[2][1].params).toEqual({after: 1});
    expect(refreshRevision).toHaveBeenCalledWith(1);
    expect(client.items()).toHaveLength(0);
  });

  it('does not resurrect a removed message when a late POST receipt arrives', async () => {
    const {client, http} = fixture();
    await client.attach('thread', 'owner');
    const intent = client.intent('queue', 1)!;
    const pending = new Subject<{accepted: boolean; item: SessionSubmission}>();
    http.post.mockReturnValue(pending);
    const submitted = client.submit(intent, 'review', 0);
    const removed = item({request_id: intent.request_id, version: 2, state: 'removed'});
    http.get.mockReturnValue(of(page([removed], {cursor: 2, reset: false})));
    await client.refresh();
    pending.next({accepted: true, item: item({request_id: intent.request_id})});
    expect(await submitted).toMatchObject({ok: true});
    expect(client.queued()).toHaveLength(0);
  });

  it('uses the captured target and refuses ambiguous acceptance or mismatched identities', async () => {
    const {client, http} = fixture();
    await client.attach('thread', 'owner');
    expect(client.intent('steer', 2)).toBeNull();
    client.observeOpening(1, 'different-owner');
    expect(client.intent('steer', 1)).toBeNull();
    client.observeOpening(1, 'turn-one');
    const intent = client.intent('steer', 1)!;
    http.post.mockReturnValueOnce(of({accepted: false})).mockReturnValueOnce(of({
      accepted: true, item: item({action: 'steer', request_id: 'other'}),
    })).mockReturnValueOnce(throwError(() => ({status: 409})));
    expect((await client.submit(intent, 'Safari first', 0)).ok).toBe(false);
    expect((await client.submit(intent, 'Safari first', 0)).ok).toBe(false);
    expect(await client.submit(intent, 'Safari first', 0)).toMatchObject({ok: false, stale: true});
    for (const [url, body] of http.post.mock.calls) {
      expect(url).toMatch(/\/submissions$/);
      expect(body).toEqual({action: 'steer', content: 'Safari first', expected_conversation_revision: 0,
        activation_id: 'turn-one', target_turn_id: 1, request_id: intent.request_id});
    }
  });

  it('edits with the observed version and retries a masked mutation once with the same key', async () => {
    const {client, http} = fixture();
    await client.attach('thread', 'owner');
    const edited = item({version: 2, content: 'edited'});
    const answer = vi.fn().mockReturnValueOnce(throwError(() => ({status: 0})))
      .mockReturnValueOnce(of({accepted: true, item: edited}));
    http.patch.mockReturnValue(defer(answer));
    http.get.mockReturnValue(of(page([edited], {cursor: 2})));
    expect(await client.mutate({type: 'edit', item: item(), content: 'edited'})).toBe(true);
    expect(http.patch).toHaveBeenCalledOnce();
    expect(answer).toHaveBeenCalledTimes(2);
    expect(http.patch.mock.calls[0][1]).toEqual({
      expected_version: 1, expected_conversation_revision: 0, content: 'edited', request_id: expect.any(String),
    });
    const starting = item({version: 3, state: 'starting'});
    http.delete.mockReturnValue(throwError(() => ({status: 409, error: {detail: {item: starting}}})));
    http.get.mockReturnValue(of(page([starting], {cursor: 3})));
    expect(await client.mutate({type: 'remove', item: edited})).toBe(false);
    expect(client.queued()[0].state).toBe('starting');
    expect(client.error()).toBe('chat.followUp.conflict');
  });

  it('keeps corrections separate through Stop, review, resume and tail promotion', async () => {
    const {client, http} = fixture();
    const steer = item({id: 'c', request_id: 'c', action: 'steer', state: 'held', ordinal: 2});
    const last = item({id: 'last', ordinal: 3});
    http.get.mockReturnValueOnce(of(page([item(), steer, last])));
    await client.attach('thread', 'owner');
    expect(client.queued().map(i => i.id)).toEqual(['one', 'last']);
    expect(client.corrections()).toEqual([steer]);
    http.get.mockReturnValueOnce(of(page([item({state: 'paused', version: 2}),
      {...steer, version: 2, state: 'review'}], {cursor: 2, reset: false})));
    await client.refresh();
    expect(client.paused()).toBe(true);
    expect(client.corrections()[0].state).toBe('review');
    http.post.mockReturnValueOnce(of({accepted: true, item: null}));
    http.get.mockReturnValueOnce(of(page([item({version: 3}), last,
      {...steer, version: 3, ordinal: 4, state: 'waiting'}], {cursor: 3})));
    await client.mutate({type: 'resume'});
    expect(http.post.mock.calls[0][0]).toMatch(/\/submissions\/resume$/);
    expect(client.queued().map(i => i.id)).toEqual(['one', 'last', 'c']);
    expect(client.paused()).toBe(false);
  });
});

describe('the consuming turn owns the prompt and corrections', () => {
  it('keeps older page prompts out of the live tail while waiting for the next opening', () => {
    const latest = historyToTurns([{
      seq: '80', turn_number: 27, created_at: null, tool_calls: null, id: 'last', role: 'ai', content: 'done',
    }]);
    const prompt = (turn: number) => item({
      id: String(turn), state: 'started', message_id: `prompt-${turn}`, turn_id: turn,
    });
    expect(projectSubmissions(latest, [prompt(1), prompt(28)]).map(t => t.id)).toEqual(['last', 'prompt-28']);
  });

  it('merges answer first and restores equal corrections after the batch in lossless sequence order', () => {
    const row = {turn_number: 1, created_at: null, tool_calls: null};
    const batch = {...row, seq: '9007199254740992', id: 'tools', role: 'ai', content: '',
      tool_calls: [{id: 'a', name: 'a', args: {}}, {id: 'b', name: 'b', args: {}}]};
    const answer = {...row, seq: '9007199254740995', id: 'answer', role: 'ai', content: 'done'};
    const next = {...row, seq: '9007199254740991', turn_number: 2, id: 'next', role: 'ai', content: 'later'};
    const first = item({id: 'one', action: 'steer', state: 'included', after_tool_id: 'b'});
    const second = {...first, id: 'two', ordinal: 2};
    const started = item({id: 'third', state: 'started', message_id: 'prompt', turn_id: 2});
    const delivered = [first, second, started];
    const live = projectSubmissions(historyToTurns([batch, next, answer]), delivered);
    const history = historyToTurns([batch, next, answer,
      {...row, seq: '9007199254740990', turn_number: 2, role: 'human', content: 'review', id: 'prompt'},
      {...row, seq: '9007199254740994', role: 'correction', content: 'review', id: 'two'},
      {...row, seq: '9007199254740993', role: 'correction', content: 'review', id: 'one'}]);
    for (const turns of [live, history, projectSubmissions(history, delivered)]) {
      expect(turns.map(turn => turn.id)).toEqual(['tools', 'prompt', 'next']);
      const turn = turns[0];
      expect(turn.kind === 'assistant' && turn.events.map(e => e.kind === 'correction' ? e.id : e.kind))
        .toEqual(['tool_call', 'tool_call', 'one', 'two', 'text']);
    }
  });
});
