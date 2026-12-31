/** Elements that start a new line: words on both sides of their edge are not one word. */
const BLOCKS = new Set([
    'ADDRESS', 'ARTICLE', 'ASIDE', 'BLOCKQUOTE', 'DD', 'DETAILS', 'DIV', 'DL', 'DT', 'FIGCAPTION',
    'FIGURE', 'H1', 'H2', 'H3', 'H4', 'H5', 'H6', 'HR', 'LI', 'OL', 'P', 'PRE', 'SECTION',
    'SUMMARY', 'TABLE', 'TBODY', 'TD', 'TFOOT', 'TH', 'THEAD', 'TR', 'UL',
]);

/** Drawn beside the text, not part of it: labels, icon names, and the second copy of a formula. */
const NOT_SAID = 'summary, .code-copy-btn, .katex-mathml';

/** More marks than this help nobody and slow the page down. */
const MAX_MARKS = 200;

/**
 * Where the words stand in rendered text, in reading order.
 *
 * Rendering splits text: `invoice_id` in a code block can be three elements,
 * and `**in**voice` two. So the text of all nodes is read as one string, with
 * a break where the reader sees a new line. A word that the rendering changed
 * (part of a link address, for example) is simply not found.
 *
 * @param words lower-cased; a phrase is one element with spaces
 */
export function findWords(root: Node, words: readonly string[]): Range[] {
    const wanted = words.filter((word) => word.trim());
    if (!wanted.length) return [];
    const {text, pieces} = readText(root);

    const hits: Array<{start: number; end: number}> = [];
    for (const word of wanted) {
        for (let at = text.indexOf(word); at >= 0; at = text.indexOf(word, at + word.length)) {
            hits.push({start: at, end: at + word.length});
        }
    }
    hits.sort((a, b) => a.start - b.start || b.end - a.end);

    return hits.slice(0, MAX_MARKS).map(({start, end}) => {
        const range = root.ownerDocument!.createRange();
        const first = pieceAt(pieces, start);
        const last = pieceAt(pieces, end - 1);
        range.setStart(first.node, start - first.start);
        range.setEnd(last.node, end - last.start);
        return range;
    });
}

interface Piece {
    node: Text;
    /** Where the node's text begins in the joined text. */
    start: number;
}

function readText(root: Node): {text: string; pieces: Piece[]} {
    const pieces: Piece[] = [];
    let text = '';
    let block: Node | null = null;
    let newLine = false;
    const walker = root.ownerDocument!.createTreeWalker(
        root,
        NodeFilter.SHOW_TEXT | NodeFilter.SHOW_ELEMENT,
        (node) => node instanceof Element && node.matches(NOT_SAID)
            ? NodeFilter.FILTER_REJECT
            : NodeFilter.FILTER_ACCEPT,
    );
    for (let node = walker.nextNode(); node; node = walker.nextNode()) {
        if (node instanceof Element) {
            newLine ||= node.tagName === 'BR';
            continue;
        }
        const data = (node as Text).data;
        if (!data) continue;
        const own = blockOf(node, root);
        if (text && (newLine || own !== block)) text += '\n';
        block = own;
        newLine = false;
        pieces.push({node: node as Text, start: text.length});
        text += lower(data);
    }
    return {text, pieces};
}

function blockOf(node: Node, root: Node): Node {
    let at: Node = node;
    while (at !== root && at.parentNode && !BLOCKS.has((at as Element).tagName)) at = at.parentNode;
    return at;
}

/** Lower case with the length kept, so that a position here is a position in the page. */
function lower(data: string): string {
    const text = data.replace(/\u00a0/g, ' ');
    const small = text.toLowerCase();
    if (small.length === text.length) return small;
    return Array.from(text, (c) => c.toLowerCase().length === c.length ? c.toLowerCase() : c).join('');
}

function pieceAt(pieces: readonly Piece[], at: number): Piece {
    let low = 0;
    let high = pieces.length - 1;
    while (low < high) {
        const middle = (low + high + 1) >> 1;
        if (pieces[middle].start <= at) low = middle;
        else high = middle - 1;
    }
    return pieces[low];
}
