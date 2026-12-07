import {readFileSync} from 'node:fs';
import {dirname, join} from 'node:path';
import {fileURLToPath} from 'node:url';
import {describe, expect, it} from 'vitest';
import {
  catalogModelColor,
  isHexColor,
  isModelColorKey,
  isModelMaker,
  MODEL_COLOR_KEYS,
  MODEL_MAKERS,
  modelColorKeyName,
  modelColorVar,
  modelMakerKey,
  parseHexColor,
} from './model-color';

describe('modelColorVar', () => {
  it("uses the admin's own hex as it is, lower-cased", () => {
    expect(modelColorVar({custom: '#3b82f6', default: 'copper'})).toBe('#3b82f6');
    expect(modelColorVar({custom: '#3B82F6', default: 'copper'})).toBe('#3b82f6');
  });

  it("paints a key with the current theme's token", () => {
    for (const key of MODEL_COLOR_KEYS) {
      expect(modelColorVar({custom: null, default: key})).toBe(`var(--model-${key})`);
    }
    expect(modelColorVar({custom: null, default: 'none'})).toBe('var(--model-none)');
  });

  it('paints a key it does not know, or a custom value that is not a hex, as none', () => {
    expect(modelColorVar({custom: null, default: 'rose'})).toBe('var(--model-none)');
    expect(modelColorVar({custom: null, default: 'x); background: url(x'})).toBe('var(--model-none)');
    expect(modelColorVar({custom: 'red', default: 'lapis'})).toBe('var(--model-lapis)');
  });
});

describe('catalogModelColor', () => {
  it("reads a catalog row's stored colour into the legion's shape", () => {
    expect(catalogModelColor({color: null, default_color: 'copper'})).toEqual({custom: null, default: 'copper'});
    expect(catalogModelColor({color: 'teal', default_color: 'copper'})).toEqual({custom: null, default: 'teal'});
    expect(catalogModelColor({color: '#3B82F6', default_color: 'grey'})).toEqual({custom: '#3b82f6', default: 'grey'});
  });

  it('falls back to none for a row from a server without colours', () => {
    expect(catalogModelColor({})).toEqual({custom: null, default: 'none'});
  });
});

describe('colour values', () => {
  it('takes a hex with or without #, in either case, and nothing else', () => {
    expect(parseHexColor('#3B82F6')).toBe('#3b82f6');
    expect(parseHexColor(' 3b82f6 ')).toBe('#3b82f6');
    for (const bad of ['', '#', '#fff', '#3b82f6ff', 'blue', 'copper', '##3b82f6']) {
      expect(parseHexColor(bad), bad).toBeNull();
    }
  });

  it('knows the eight keys and the eleven makers the server sends', () => {
    expect(MODEL_COLOR_KEYS).toEqual(['copper', 'lapis', 'grey', 'ink', 'teal', 'violet', 'mauve', 'olive']);
    expect(isModelColorKey('ink')).toBe(true);
    expect(isModelColorKey('none')).toBe(false);
    expect(isModelMaker('zai')).toBe(true);
    expect(isModelMaker('openrouter')).toBe(false);
    expect(isHexColor('#ABCDEF')).toBe(true);
    expect(isHexColor('abcdef')).toBe(false);
  });
});

describe('the server contract', () => {
  it("lists the same keys and makers as the server's map", () => {
    // The keys are part of the API contract: a key or maker the server adds
    // must reach this file (and the theme maps, and the names) as well.
    const py = readFileSync(
      join(dirname(fileURLToPath(import.meta.url)), '../../../../../src/shared/model_makers.py'),
      'utf8',
    );
    const constants = (prefix: string) =>
      [...py.matchAll(new RegExp(`^${prefix}_[A-Z]+ = "([a-z]+)"$`, 'gm'))].map((m) => m[1]);
    expect(constants('COLOR').filter((key) => key !== 'none')).toEqual([...MODEL_COLOR_KEYS]);
    expect(constants('MAKER')).toEqual([...MODEL_MAKERS]);
  });
});

describe('colour and maker names', () => {
  const i18n = join(dirname(fileURLToPath(import.meta.url)), '..', '..', '..', 'assets', 'i18n');

  function lookup(file: string, key: string): unknown {
    const tree = JSON.parse(readFileSync(join(i18n, file), 'utf8')) as Record<string, unknown>;
    return key.split('.').reduce<unknown>((node, part) => (node as Record<string, unknown> | undefined)?.[part], tree);
  }

  it('every maker and every key has a display name in both languages', () => {
    for (const file of ['en.json', 'de-DE.json']) {
      for (const maker of MODEL_MAKERS) {
        expect(typeof lookup(file, modelMakerKey(maker)), `${file} ${maker}`).toBe('string');
      }
      for (const key of MODEL_COLOR_KEYS) {
        expect(typeof lookup(file, modelColorKeyName(key)), `${file} ${key}`).toBe('string');
      }
    }
  });
});
