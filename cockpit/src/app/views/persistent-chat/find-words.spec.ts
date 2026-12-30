import {describe, expect, it} from 'vitest';
import {findWords} from './find-words';

function page(html: string): HTMLElement {
    const root = document.createElement('div');
    root.innerHTML = html;
    return root;
}
const texts = (html: string, ...words: string[]) => findWords(page(html), words).map(String);

describe('findWords', () => {
    it('ignores case and gives the hits in reading order', () => {
        expect(texts('<p>The Export of an INVOICE, exported.</p>', 'invoice', 'export'))
            .toEqual(['Export', 'INVOICE', 'export']);
    });

    it('finds a word that highlighting or emphasis splits', () => {
        const [range] = findWords(page('<pre><code><span>invoice</span><span>_</span><span>id</span> = 1</code></pre>'), ['invoice_id']);
        expect(String(range)).toBe('invoice_id');
        expect(range.startContainer).not.toBe(range.endContainer);
        expect(texts('<p>an <strong>in</strong>voice</p>', 'invoice')).toEqual(['invoice']);
    });

    it('does not join words over the edge of a block or a line break', () => {
        expect(texts('<p>in</p><p>voice</p>', 'invoice')).toEqual([]);
        expect(texts('<table><tr><td>in</td><td>voice</td></tr></table>', 'invoice')).toEqual([]);
        expect(texts('one in<br>voice', 'invoice')).toEqual([]);
    });

    it('finds a phrase, with a space that does not break', () => {
        expect(texts('<p>the <em>paid</em> invoice</p>', 'paid invoice')).toEqual(['paid invoice']);
        expect(texts('<p>the paid&nbsp;invoice</p>', 'paid invoice')).toEqual(['paid\u00a0invoice']);
    });

    it('skips what stands beside the text', () => {
        expect(texts(
            '<details><summary>copy</summary><button class="code-copy-btn">copy</button><p>copy that</p></details>' +
            '<span class="katex-mathml">copy</span>', 'copy',
        )).toEqual(['copy']);
    });

    it('keeps its place behind letters that get longer in lower case', () => {
        expect('İ'.toLowerCase().length).toBe(2);
        expect(texts('<p>İİİ zebra ÄPFEL</p>', 'zebra', 'äpfel')).toEqual(['zebra', 'ÄPFEL']);
    });

    it('finds nothing for no words, blank words and changed words', () => {
        expect(texts('<p>text</p>')).toEqual([]);
        expect(texts('<p>text</p>', '', ' ')).toEqual([]);
        expect(texts('<p>text</p>', 'https://')).toEqual([]);
    });

    it('stops at a number of marks a page can carry', () => {
        expect(texts(`<p>${'ab '.repeat(5000)}</p>`, 'ab')).toHaveLength(200);
    });
});
