import { describe, expect, it } from 'vitest';

import de from '../assets/i18n/de-DE.json';

/**
 * The German Cockpit says "Sie" everywhere (owner's decision, 2026-12-23).
 * Text that speaks to the agent and not to the person keeps the "du".
 */
const SPOKEN_TO_THE_AGENT = new Set([
  'chat.workspaceOffer.continueMessage',
  'experts.editor.personaPlaceholder',
]);

const INFORMAL_PRONOUN = /\b(du|dich|dir|dein(e|en|em|er|es)?|euch|euer|eure[mnrs]?)\b/i;

// The verbs a hint starts with. "Suche", "Teile" and "Warte auf …" are left
// out: they are nouns, or say what SRW is doing.
const INFORMAL_REQUEST = new RegExp(
  '(^|[.!?:;,–—] )(' +
    'aktiviere|aktualisiere|beende|benenne|beschreibe|bestätige|brich|entferne|erlaube|erstelle|' +
    'fülle|füge|gib|klicke|konfiguriere|kopiere|lade|lass|lege|lies|lösche|melde|nimm|nutze|' +
    'öffne|ordne|passe|prüfe|registriere|rufe|schließe|schreibe|sende|setze|speichere|starte|' +
    'stelle|trage|überlege|verknüpfe|versuche?|verwende|verwirf|wähle|wechsle|wende' +
    ')\\b(?! Sie\\b)',
  'i',
);

function texts(node: unknown, path: string[] = []): [string, string][] {
  if (typeof node === 'string') return [[path.join('.'), node]];
  if (!node || typeof node !== 'object') return [];
  return Object.entries(node).flatMap(([key, value]) => texts(value, [...path, key]));
}

describe('German texts', () => {
  const spoken = texts(de)
    .filter(([key]) => !SPOKEN_TO_THE_AGENT.has(key))
    // A quoted example of what a person tells the agent.
    .map(([key, text]) => [key, text.replace(/„[^“]*“/g, '')]);

  it('address the person with "Sie"', () => {
    expect(spoken.filter(([, text]) => INFORMAL_PRONOUN.test(text))).toEqual([]);
  });

  it('ask with "Wählen Sie", not with "Wähle"', () => {
    expect(
      spoken.filter(([, text]) => /^\S+ /.test(text) && INFORMAL_REQUEST.test(text)),
    ).toEqual([]);
  });
});
