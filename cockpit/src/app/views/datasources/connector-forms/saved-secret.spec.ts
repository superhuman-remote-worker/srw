import {describe, expect, it} from 'vitest';

import {asksForSecretAgain, pointsToAnotherHost} from './saved-secret';

describe('pointsToAnotherHost', () => {
  it.each([
    ['https://a.test/x', 'https://a.test/y?z=1', false],
    ['https://a.test/x', 'https://A.test:443/x', false],
    ['https://a.test/x', 'http://a.test/x', true],
    ['https://a.test/x', 'https://a.test:8443/x', true],
    ['https://a.test/x', 'https://b.test/x', true],
    ['bolt://a.test:7687', 'bolt://a.test:7687/db', false],
    ['bolt://a.test:7687', 'bolt://b.test:7687', true],
    [null, 'https://a.test', true],
    ['https://a.test', '  ', false],
  ])('%s to %s: %s', (saved, typed, moved) => {
    expect(pointsToAnotherHost(saved, typed)).toBe(moved);
  });
});

describe('asksForSecretAgain', () => {
  it('reads the code of a refusal and of a Test result', () => {
    const code = 'connector_secret_required';
    expect(asksForSecretAgain({error: {detail: {code, message: 'x'}}})).toBe(true);
    expect(asksForSecretAgain({status: 'error', message: 'x', details: {code}})).toBe(true);
    expect(asksForSecretAgain({error: {detail: 'Bad URL'}})).toBe(false);
    expect(asksForSecretAgain({status: 'ok', message: 'x'})).toBe(false);
    expect(asksForSecretAgain(null)).toBe(false);
  });
});
