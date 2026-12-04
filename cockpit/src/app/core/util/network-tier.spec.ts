import {describe, expect, it} from 'vitest';
import {
  NETWORK_TIERS,
  isNetworkTier,
  networkChoiceAllowed,
  networkFactOf,
  networkFactText,
  networkOptions,
} from './network-tier';
import en from '../../../assets/i18n/en.json';
import de from '../../../assets/i18n/de-DE.json';

/** Resolves a key against a real catalogue and fills `{{name}}` placeholders. */
function translator(catalogue: Record<string, unknown>) {
  return (key: string, params: Record<string, unknown> = {}): string => {
    const value = key.split('.').reduce<unknown>((node, part) => (node as Record<string, unknown> | undefined)?.[part], catalogue);
    if (typeof value !== 'string') return key;
    return value.replace(/\{\{\s*(\w+)\s*\}\}/g, (_, name: string) => String(params[name] ?? ''));
  };
}
const t = translator(en);

describe('network tiers', () => {
  it('knows the three networks in reach order, and nothing else', () => {
    expect(NETWORK_TIERS).toEqual(['no-internet', 'internet-only', 'home-allowed']);
    expect(isNetworkTier('no-internet')).toBe(true);
    expect(isNetworkTier('offline')).toBe(false);
    expect(isNetworkTier(null)).toBe(false);
  });

  it('names every network and every source in both languages', () => {
    for (const catalogue of [en, de]) {
      const tr = translator(catalogue);
      for (const tier of NETWORK_TIERS) expect(tr(`network.tier.${tier}`)).not.toBe(`network.tier.${tier}`);
      for (const source of ['job', 'session', 'lineage', 'project', 'installation']) {
        expect(tr(`network.source.${source}`)).not.toBe(`network.source.${source}`);
      }
    }
    expect(translator(de)('network.tier.no-internet')).toBe('Kein Internet');
  });
});

describe('networkFactOf / networkFactText', () => {
  it('reads the network and where it came from', () => {
    const fact = networkFactOf({network_tier: 'no-internet', network_tier_source: 'project'});
    expect(fact).toEqual({tier: 'no-internet', source: 'project'});
    expect(networkFactText(fact!, t)).toBe('No internet (project default)');
  });

  it('says each source in words', () => {
    const text = (source: string) => networkFactText(networkFactOf({network_tier: 'internet-only', network_tier_source: source})!, t);
    expect(text('job')).toBe('Internet only (set on this job)');
    expect(text('session')).toBe('Internet only (set on this session)');
    expect(text('lineage')).toBe('Internet only (from the job or session that started it)');
    expect(text('installation')).toBe('Internet only (installation default)');
  });

  it('shows the bare network when the source is unknown', () => {
    for (const source of [null, undefined, 'somewhere']) {
      const fact = networkFactOf({network_tier: 'home-allowed', network_tier_source: source});
      expect(fact).toEqual({tier: 'home-allowed', source: null});
      expect(networkFactText(fact!, t)).toBe('Home LAN allowed');
    }
  });

  it('has nothing for work without a network of its own or a name it does not know', () => {
    expect(networkFactOf({network_tier: null, network_tier_source: 'project'})).toBeNull();
    expect(networkFactOf({})).toBeNull();
    expect(networkFactOf(null)).toBeNull();
    expect(networkFactOf({network_tier: 'intranet'})).toBeNull();
  });
});

describe('networkOptions', () => {
  const CHOICES = [
    {tier: 'home-allowed' as const, allowed: false},
    {tier: 'no-internet' as const, allowed: true},
    {tier: 'internet-only' as const, allowed: true},
  ];

  it('lists the choices narrowest first, a wider one disabled with who can choose it', () => {
    expect(networkOptions(CHOICES, t)).toEqual([
      {value: 'no-internet', label: 'No internet', disabled: false},
      {value: 'internet-only', label: 'Internet only', disabled: false},
      {value: 'home-allowed', label: 'Home LAN allowed (Only an administrator can choose a wider network)', disabled: true},
    ]);
  });

  it('keeps a stored value the installation no longer offers, disabled, saying so', () => {
    const options = networkOptions([{tier: 'internet-only', allowed: true}], t, 'no-internet');
    expect(options.map((o) => o.value)).toEqual(['no-internet', 'internet-only']);
    expect(options[0]).toEqual({value: 'no-internet', label: 'No internet (not offered on this installation)', disabled: true});
    // A value that is listed is not repeated.
    expect(networkOptions(CHOICES, t, 'home-allowed')).toHaveLength(3);
  });

  it('offers nothing without choices', () => {
    expect(networkOptions(undefined, t)).toEqual([]);
    expect(networkOptions(null, t)).toEqual([]);
  });

  it('allows only a listed, allowed network', () => {
    expect(networkChoiceAllowed(CHOICES, 'no-internet')).toBe(true);
    expect(networkChoiceAllowed(CHOICES, 'home-allowed')).toBe(false);
    expect(networkChoiceAllowed([], 'no-internet')).toBe(false);
    expect(networkChoiceAllowed(null, 'no-internet')).toBe(false);
  });
});
