/** Mac, iPhone and iPad: ⌘ is the command key there, Ctrl everywhere else. */
export function isApplePlatform(platform = globalThis.navigator?.platform ?? ''): boolean {
  return /^(Mac|iPhone|iPad|iPod)/i.test(platform);
}

type ChordEvent = Pick<KeyboardEvent, 'key' | 'ctrlKey' | 'metaKey' | 'altKey' | 'shiftKey' | 'isComposing'>;

/** ⌘ + the letter on Apple devices, Ctrl + the letter elsewhere, with no other modifier. */
export function isCommandKey(event: ChordEvent, letter: string, apple = isApplePlatform()): boolean {
  return !event.isComposing
    && !event.altKey
    && !event.shiftKey
    && (apple ? event.metaKey && !event.ctrlKey : event.ctrlKey && !event.metaKey)
    && event.key.toLowerCase() === letter;
}

/** The label of such a shortcut: `⌘K` or `Ctrl K`. */
export function commandKeyLabel(letter: string, apple = isApplePlatform()): string {
  return apple ? `⌘${letter.toUpperCase()}` : `Ctrl ${letter.toUpperCase()}`;
}
