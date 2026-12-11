import {describe, expect, it} from 'vitest';
import {uuidParam} from './uuid-param';

describe('uuidParam', () => {
  const id = '0f8fad5b-d9cb-469f-a165-70867728950e';

  it.each([
    [id, id],
    [`  ${id.toUpperCase()} `, id],
    ['0f8fad5b', null],
    ['../me/legion', null],
    [`${id}/../../me/legion`, null],
    [`${id}?x=1`, null],
    ['', null],
    [null, null],
    [undefined, null],
  ])('uuidParam(%j) → %j', (raw, expected) => {
    expect(uuidParam(raw)).toBe(expected);
  });
});
