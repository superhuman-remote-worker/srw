import {beforeEach, describe, expect, it} from 'vitest';
import {parseTurnParam, SearchTargetService} from './search-target.service';

describe('SearchTargetService', () => {
  let service: SearchTargetService;
  const handed = {threadId: 't', messageId: 'm', turnNumber: 4, words: ['zebra']};
  beforeEach(() => { service = new SearchTargetService(); });

  it('joins the words of the click with the message of the address', () => {
    service.hand(handed);
    expect(service.target(), 'the address decides').toBeNull();
    service.open('t', 'm', null);
    expect(service.target()).toEqual(handed);
  });

  it('gives a link without a click no words, and never the words of another result', () => {
    service.hand(handed);
    service.open('t', 'other', 7);
    expect(service.target()).toEqual({threadId: 't', messageId: 'other', turnNumber: 7, words: []});
    service.open('t', 'm', 4);
    expect(service.target()?.words).toEqual([]);
  });

  it('makes a new request of the same message', () => {
    service.open('t', 'm', 4);
    const first = service.target()!;
    service.finish(first);
    service.open('t', 'm', 4);
    expect(service.target()).toEqual(first);
    expect(service.target()).not.toBe(first);
  });

  it('takes a second click while the first is still under way, although the address does not change', () => {
    service.open('t', 'm', 4);
    const first = service.target();
    service.hand(handed);
    expect(service.target()).not.toBe(first);
    expect(service.target()?.words).toEqual(['zebra']);
  });

  it('an old jump that ends does not take the new one with it', () => {
    service.open('t', 'm', 4);
    const first = service.target()!;
    service.open('t', 'n', 5);
    service.finish(first);
    expect(service.target()?.messageId).toBe('n');
    service.finish();
    expect(service.target()).toBeNull();
  });
});

describe('parseTurnParam', () => {
  it('reads a turn number and nothing else', () => {
    expect(parseTurnParam('17')).toBe(17);
    expect(parseTurnParam('0')).toBe(0);
    for (const value of [null, undefined, '', '-1', '1.5', '1e3', 'x', '99999999999']) {
      expect(parseTurnParam(value)).toBeNull();
    }
  });
});
