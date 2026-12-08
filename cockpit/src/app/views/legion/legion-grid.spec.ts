import {describe, expect, it} from 'vitest';
import {moveInGrid, replacementCell} from './legion-grid';

const ROWS = [
  ['n:a', 'o:a', 'u:job:1', 'u:job:2', 'u:job:3'],
  ['n:b', 'u:session:4'],
  ['all'],
];

describe('replacementCell', () => {
  it('takes the next cell of the same frame that is still there', () => {
    const next = [['n:a', 'o:a', 'u:job:1', 'u:job:3'], ROWS[1], ROWS[2]];
    expect(replacementCell(ROWS, next, 'u:job:2')).toBe('u:job:3');
  });

  it('takes the previous cell when the lost one was the frame\'s last', () => {
    const next = [['n:a', 'o:a', 'u:job:1', 'u:job:2'], ROWS[1], ROWS[2]];
    expect(replacementCell(ROWS, next, 'u:job:3')).toBe('u:job:2');
  });

  it('falls back to the first cell when the whole frame left', () => {
    expect(replacementCell(ROWS, [ROWS[1], ROWS[2]], 'u:job:2')).toBe('n:b');
    expect(replacementCell([], [ROWS[1]], 'u:job:2')).toBe('n:b');
  });

  it('is null when nothing is left', () => {
    expect(replacementCell(ROWS, [], 'u:job:2')).toBeNull();
  });
});

describe('moveInGrid', () => {
  it.each([
    ['u:job:3', 'ArrowRight', false, 'n:b'],
    ['n:b', 'ArrowLeft', false, 'u:job:3'],
    ['u:job:2', 'ArrowDown', false, 'u:session:4'],
    ['u:session:4', 'ArrowUp', false, 'o:a'],
    ['u:job:2', 'Home', false, 'n:a'],
    ['u:job:2', 'End', false, 'u:job:3'],
    ['u:job:2', 'End', true, 'all'],
    ['all', 'Home', true, 'n:a'],
    ['all', 'ArrowRight', false, 'all'],
    ['n:a', 'ArrowLeft', false, 'n:a'],
  ])('from %s, %s (to the edge: %s) goes to %s', (from, key, toEdge, to) => {
    expect(moveInGrid(ROWS, from, key, toEdge)).toBe(to);
  });

  it('ignores any other key', () => {
    expect(moveInGrid(ROWS, 'n:a', 'Enter')).toBeNull();
  });
});
