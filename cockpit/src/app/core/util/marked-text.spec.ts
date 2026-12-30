import {describe, expect, it} from 'vitest';
import {hasEveryWord, markedText, passageAround, wordRanges} from './marked-text';

const hits = (text: string, words: string[]) =>
  markedText(text, words).filter((part) => part.hit).map((part) => part.text);

describe('markedText', () => {
  it('marks every occurrence in any case and keeps the whole text', () => {
    const parts = markedText('Invoice and INVOICE export', ['invoice', 'export']);
    expect(parts.filter((p) => p.hit).map((p) => p.text)).toEqual(['Invoice', 'INVOICE', 'export']);
    expect(parts.map((p) => p.text).join('')).toBe('Invoice and INVOICE export');
  });

  it('joins words that touch or overlap', () => {
    expect(hits('invoices', ['invoice', 'voices'])).toEqual(['invoices']);
    expect(hits('foobar', ['foo', 'bar'])).toEqual(['foobar']);
  });

  it('marks the right letters after one whose lower case is longer', () => {
    // "İ".toLowerCase() has two characters.
    expect(hits('İİ Rechnung', ['rechnung'])).toEqual(['Rechnung']);
  });

  it('marks Umlauts, phrases and signs as they stand', () => {
    expect(hits('Über die Rechnung', ['über'])).toEqual(['Über']);
    expect(hits('an invoice export', ['invoice export'])).toEqual(['invoice export']);
    expect(hits('C++ and 100%', ['c++', '%'])).toEqual(['C++', '%']);
  });

  it('is the plain text without words or matches', () => {
    expect(markedText('plain', [])).toEqual([{text: 'plain', hit: false}]);
    expect(markedText('plain', ['x', ''])).toEqual([{text: 'plain', hit: false}]);
    expect(wordRanges('', ['x'])).toEqual([]);
  });
});

describe('passageAround', () => {
  it('is one line that starts shortly before the first word', () => {
    const text = `${'before '.repeat(20)}the\n\n  Invoice   run ${'after '.repeat(100)}`;
    const passage = passageAround(text, ['invoice'])!;
    expect(passage).toMatch(/^…before /);
    expect(passage).toContain('the Invoice run after');
    expect(passage.indexOf('Invoice')).toBeLessThan(45);
    expect(passage.endsWith('…')).toBe(true);
    expect(passage.length).toBeLessThanOrEqual(302);
  });

  it('has no dots where nothing was cut, and is null without a match', () => {
    expect(passageAround('the invoice', ['invoice'])).toBe('the invoice');
    expect(passageAround('the invoice', ['export'])).toBeNull();
  });
});

it('hasEveryWord asks for all of them', () => {
  expect(hasEveryWord('Invoice Export', ['export', 'invoice'])).toBe(true);
  expect(hasEveryWord('Invoice', ['export', 'invoice'])).toBe(false);
});
