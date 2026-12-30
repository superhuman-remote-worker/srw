import {describe, expect, it} from 'vitest';
import {commandKeyLabel, isApplePlatform, isCommandKey} from './platform-keys';

const chord = (over: object) => ({
  key: 'k', ctrlKey: false, metaKey: false, altKey: false, shiftKey: false, isComposing: false, ...over,
});

describe('the command key', () => {
  it.each([['MacIntel', true], ['iPhone', true], ['iPad', true], ['Linux x86_64', false], ['Win32', false], ['', false]])(
    '%s is an Apple platform: %s', (platform, apple) => {
      expect(isApplePlatform(platform)).toBe(apple);
    });

  it('is ⌘ there and Ctrl elsewhere', () => {
    expect(isCommandKey(chord({metaKey: true}), 'k', true)).toBe(true);
    expect(isCommandKey(chord({ctrlKey: true}), 'k', true)).toBe(false);
    expect(isCommandKey(chord({ctrlKey: true}), 'k', false)).toBe(true);
    expect(isCommandKey(chord({metaKey: true}), 'k', false)).toBe(false);
    expect(commandKeyLabel('k', true)).toBe('⌘K');
    expect(commandKeyLabel('k', false)).toBe('Ctrl K');
  });

  it('takes no other modifier, letter or composed key, and any case', () => {
    expect(isCommandKey(chord({ctrlKey: true, key: 'K'}), 'k', false)).toBe(true);
    expect(isCommandKey(chord({ctrlKey: true, shiftKey: true}), 'k', false)).toBe(false);
    expect(isCommandKey(chord({ctrlKey: true, altKey: true}), 'k', false)).toBe(false);
    expect(isCommandKey(chord({ctrlKey: true, key: 'j'}), 'k', false)).toBe(false);
    expect(isCommandKey(chord({ctrlKey: true, isComposing: true}), 'k', false)).toBe(false);
    expect(isCommandKey(chord({}), 'k', false)).toBe(false);
  });
});
