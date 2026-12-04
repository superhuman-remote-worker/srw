/**
 * The network a job's or session's workspace reaches (`shared.network_tiers`
 * on the server). Each job and session has its own, fixed when it is created:
 * its own choice, else the project's default, else the installation's. Anyone
 * may choose a narrower network than the default; only an administrator may
 * choose a wider one. The server answers which choices a caller has
 * (`NetworkDefaults.choices`); the Cockpit never works that out itself.
 *
 * The interface calls it "Network", never "tier": in the workspace defaults
 * "tier" is the workspace mode.
 */
import type {NetworkChoice, NetworkTier, NetworkTierSource} from '../models/api.model';

/** In reach order, narrowest first. */
export const NETWORK_TIERS: readonly NetworkTier[] = ['no-internet', 'internet-only', 'home-allowed'];

const SOURCES: readonly NetworkTierSource[] = ['job', 'session', 'lineage', 'project', 'installation'];

type Translate = (key: string, params?: Record<string, unknown>) => string;

export function isNetworkTier(value: unknown): value is NetworkTier {
  return typeof value === 'string' && (NETWORK_TIERS as readonly string[]).includes(value);
}

/** The i18n key of a network's name ("No internet"). */
export function networkTierKey(tier: NetworkTier): string {
  return `network.tier.${tier}`;
}

/** The i18n key of where a network came from ("project default"). */
export function networkSourceKey(source: NetworkTierSource): string {
  return `network.source.${source}`;
}

/** A job's or session's network as its read returns it. */
export interface NetworkFact {
  tier: NetworkTier;
  /** Null when the read does not say where it came from. */
  source: NetworkTierSource | null;
}

/**
 * The network a job or session read carries, or null when it has none (work
 * from before jobs and sessions had a network of their own, an older server,
 * or a name this Cockpit does not know): the row is then left out rather
 * than guessed from the project.
 */
export function networkFactOf(
  read: {network_tier?: unknown; network_tier_source?: unknown} | null | undefined,
): NetworkFact | null {
  const tier = read?.network_tier;
  if (!isNetworkTier(tier)) return null;
  const source = read?.network_tier_source;
  return {
    tier,
    source: typeof source === 'string' && (SOURCES as readonly string[]).includes(source)
      ? (source as NetworkTierSource)
      : null,
  };
}

/** "No internet (project default)", or the bare name when the source is unknown. */
export function networkFactText(fact: NetworkFact, translate: Translate): string {
  const tier = translate(networkTierKey(fact.tier));
  if (!fact.source) return tier;
  return translate('network.value', {tier, source: translate(networkSourceKey(fact.source))});
}

export interface NetworkOption {
  value: NetworkTier;
  label: string;
  disabled: boolean;
}

/**
 * The options of a Network select, from the server's choices. A wider network
 * than this caller may choose stays listed, disabled, and says who can. A
 * `current` value the installation no longer offers is kept, disabled, so the
 * control still shows what is stored.
 */
export function networkOptions(
  choices: NetworkChoice[] | null | undefined,
  translate: Translate,
  current: NetworkTier | null = null,
): NetworkOption[] {
  const list: Array<NetworkChoice & {offered?: false}> = (choices ?? []).filter((c) => isNetworkTier(c.tier));
  if (current && !list.some((c) => c.tier === current)) list.push({tier: current, allowed: false, offered: false});
  // A reason is a sentence in the catalogue; inside the parentheses it is not.
  const reason = (key: string) => translate(key).replace(/\.$/, '');
  return list
    .sort((a, b) => NETWORK_TIERS.indexOf(a.tier) - NETWORK_TIERS.indexOf(b.tier))
    .map((c) => {
      const name = translate(networkTierKey(c.tier));
      if (c.allowed) return {value: c.tier, label: name, disabled: false};
      const why = reason(c.offered === false ? 'network.notOffered' : 'network.adminOnly');
      return {value: c.tier, label: `${name} (${why})`, disabled: true};
    });
}

/** Whether `tier` is one this caller may choose. */
export function networkChoiceAllowed(choices: NetworkChoice[] | null | undefined, tier: NetworkTier): boolean {
  return !!choices?.some((c) => c.tier === tier && c.allowed);
}
