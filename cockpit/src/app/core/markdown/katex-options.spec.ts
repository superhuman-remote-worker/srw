import {describe, expect, it} from 'vitest';
import {KATEX_OPTIONS} from './katex-options';

describe('KATEX_OPTIONS', () => {
    it('renders half-arrived formulas instead of throwing (streaming-safe)', () => {
        // A formula that is still being streamed (e.g. `$$\frac{` so far) must not
        // throw and blank the message — KaTeX should emit a partial and recover.
        expect(KATEX_OPTIONS.throwOnError).toBe(false);
    });

    it('has no bare $ delimiter, so a price in the text is never typeset', () => {
        // Inline $…$ math arrives as \\(…\\) from math-extension.ts.
        const lefts = (KATEX_OPTIONS.delimiters ?? []).map(d => d.left);
        expect(lefts).not.toContain('$');
    });

    it('covers display ($$, \\[) and inline (\\() delimiters', () => {
        const lefts = new Set((KATEX_OPTIONS.delimiters ?? []).map(d => d.left));
        expect(lefts).toEqual(new Set(['$$', '\\[', '\\(']));
    });

    it('flags block delimiters as display and inline delimiters as inline', () => {
        const display = new Map((KATEX_OPTIONS.delimiters ?? []).map(d => [d.left, d.display]));
        expect(display.get('$$')).toBe(true);
        expect(display.get('\\[')).toBe(true);
        expect(display.get('\\(')).toBe(false);
    });
});
