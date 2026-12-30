/** A piece of a text, `hit` where a searched word stands. */
export interface TextPart {
  text: string;
  hit: boolean;
}

/**
 * The text in lower case, and for each of its positions the position in the
 * original. `toLowerCase()` can change a text's length ("İ" becomes two
 * characters), so its positions alone do not lead back.
 */
function folded(text: string): {lower: string; at: number[]} {
  let lower = '';
  const at: number[] = [];
  let from = 0;
  for (const char of text) {
    const small = char.toLowerCase();
    for (let i = 0; i < small.length; i++) at.push(from);
    lower += small;
    from += char.length;
  }
  at.push(from);
  return {lower, at};
}

/** Where the words (lower case) stand in the text, joined where they touch or overlap. */
export function wordRanges(text: string, words: readonly string[]): [number, number][] {
  const {lower, at} = folded(text);
  const found: [number, number][] = [];
  for (const word of words) {
    if (!word) continue;
    for (let i = lower.indexOf(word); i >= 0; i = lower.indexOf(word, i + word.length)) {
      found.push([at[i], Math.max(at[i + word.length], at[i] + 1)]);
    }
  }
  found.sort((a, b) => a[0] - b[0] || a[1] - b[1]);
  const joined: [number, number][] = [];
  for (const [start, end] of found) {
    const last = joined.at(-1);
    if (last && start <= last[1]) last[1] = Math.max(last[1], end);
    else joined.push([start, end]);
  }
  return joined;
}

/** The text in pieces, for a template that shows the words in bold. */
export function markedText(text: string, words: readonly string[]): TextPart[] {
  const parts: TextPart[] = [];
  let from = 0;
  for (const [start, end] of wordRanges(text, words)) {
    if (start > from) parts.push({text: text.slice(from, start), hit: false});
    parts.push({text: text.slice(start, end), hit: true});
    from = end;
  }
  if (from < text.length) parts.push({text: text.slice(from), hit: false});
  return parts;
}

/** Whether every word stands somewhere in the text. */
export function hasEveryWord(text: string, words: readonly string[]): boolean {
  const lower = text.toLowerCase();
  return words.every((word) => lower.includes(word));
}

const LEAD = 40;
const LENGTH = 300;

/** One line of the text from shortly before the first word, or null without one. */
export function passageAround(text: string, words: readonly string[]): string | null {
  const line = text.replace(/\s+/g, ' ').trim();
  const first = wordRanges(line, words)[0];
  if (!first) return null;
  let start = Math.max(0, first[0] - LEAD);
  if (start > 0) {
    // Not in the middle of a word, when the next one starts before the match.
    const space = line.indexOf(' ', start);
    if (space >= 0 && space < first[0]) start = space + 1;
  }
  const end = Math.min(line.length, start + LENGTH);
  return `${start > 0 ? '…' : ''}${line.slice(start, end)}${end < line.length ? '…' : ''}`;
}
