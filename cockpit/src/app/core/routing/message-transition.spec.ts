import {convertToParamMap} from '@angular/router';
import {describe, expect, it, vi} from 'vitest';
import {skipFadeWithinSession} from './message-transition';

function route(path: string, query: Record<string, string> = {}) {
  const parts = path.split('/').map((p) => ({path: p}));
  return {
    url: [], queryParamMap: convertToParamMap(query),
    firstChild: {url: parts, firstChild: null},
  };
}
function skipped(from: unknown, to: unknown): boolean {
  const skipTransition = vi.fn();
  skipFadeWithinSession({transition: {skipTransition}, from, to} as never);
  return skipTransition.mock.calls.length > 0;
}

describe('skipFadeWithinSession', () => {
  it('skips the fade to a message of the open session, and back to the plain address', () => {
    expect(skipped(route('sessions/a'), route('sessions/a', {message: 'm'}))).toBe(true);
    expect(skipped(route('sessions/a', {message: 'm'}), route('sessions/a'))).toBe(true);
  });

  it('keeps it for another session, another page and another query', () => {
    expect(skipped(route('sessions/a'), route('sessions/b', {message: 'm'}))).toBe(false);
    expect(skipped(route('sessions/new'), route('sessions/b'))).toBe(false);
    expect(skipped(route('jobs', {tab: '1'}), route('jobs', {tab: '2'}))).toBe(false);
  });
});
