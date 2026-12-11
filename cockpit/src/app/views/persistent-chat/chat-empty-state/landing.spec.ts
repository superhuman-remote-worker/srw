import {describe, expect, it} from 'vitest';
import {
  type EmptyStateVariant,
  type LandingCentre,
  landingCentre,
  landingReadsLegion,
  landingRoom,
  landingShowsSubtitle,
  landingUsesLegionGeometry,
  shouldFocusComposerOnOpen,
} from './landing';

describe('landingCentre', () => {
  it.each<[EmptyStateVariant, boolean, boolean, boolean, LandingCentre]>([
    // The legion draws once its read is in.
    ['draft', false, true, false, 'legion'],
    ['ready', false, true, false, 'legion'],
    // Undecided switch, first read on its way, or a failed first read: quiet.
    ['draft', false, false, false, 'quiet'],
    ['ready', false, false, false, 'quiet'],
    // Switch off, or an old server's 404: the starter prompts.
    ['draft', true, false, false, 'prompts'],
    ['ready', true, false, false, 'prompts'],
    ['draft', true, true, false, 'prompts'],
    // recovery keeps its own content and never shows the legion.
    ['recovery', false, true, false, 'prompts'],
    ['recovery', false, false, false, 'prompts'],
    // A draft above a refused start's recovery card stays as it was before
    // the legion, whatever the switch and the read say.
    ['draft', false, true, true, 'prompts'],
    ['draft', false, false, true, 'prompts'],
    ['draft', true, false, true, 'prompts'],
  ])('%s, starter prompts %s, a read %s, recovering %s → %s', (variant, prompts, hasRead, recovering, centre) => {
    expect(landingCentre(variant, prompts, hasRead, recovering)).toBe(centre);
  });
});

describe('landingReadsLegion', () => {
  it.each<[EmptyStateVariant, boolean, boolean]>([
    ['draft', false, true],
    ['ready', false, true],
    ['draft', true, false],
    ['recovery', false, false],
  ])('%s, recovering %s → %s', (variant, recovering, expected) => {
    expect(landingReadsLegion(variant, recovering)).toBe(expected);
  });
});

describe('landingUsesLegionGeometry', () => {
  it.each<[LandingCentre, boolean | null, boolean]>([
    ['legion', null, true],
    ['legion', true, true],
    // Folded away: back to today's geometry.
    ['legion', false, false],
    // Today's geometry over the prompts and while quiet.
    ['prompts', null, false],
    ['prompts', true, false],
    ['quiet', null, false],
  ])('%s, shown %s → %s', (centre, shown, expected) => {
    expect(landingUsesLegionGeometry(centre, shown)).toBe(expected);
  });
});

describe('landingShowsSubtitle', () => {
  it.each<[EmptyStateVariant, LandingCentre, boolean, boolean]>([
    // ready drops "…pick a starting point below" unless the prompts are there.
    ['ready', 'legion', false, false],
    ['ready', 'quiet', false, false],
    ['ready', 'prompts', false, true],
    // …and keeps the workspace-creation message whatever the middle shows.
    ['ready', 'legion', true, true],
    ['ready', 'quiet', true, true],
    // draft has none: its sentence is the composer's placeholder (D16).
    ['draft', 'legion', false, false],
    ['draft', 'quiet', false, false],
    ['draft', 'prompts', false, false],
    // recovery keeps its own.
    ['recovery', 'prompts', false, true],
  ])('%s over %s, creating %s → %s', (variant, centre, creating, expected) => {
    expect(landingShowsSubtitle(variant, centre, creating)).toBe(expected);
  });
});

describe('landingRoom', () => {
  it('is the scroller content height less what stays around the legion', () => {
    // 1280×800 with board J's geometry: a 723 px scroller with 16 px padding
    // each side, a landing 600 px tall of which the legion takes 300.
    expect(landingRoom({scrollerClientPx: 723, scrollerPaddingPx: 32, landingPx: 600, legionPx: 300})).toBe(391);
  });

  it('does not depend on how the legion is folded right now', () => {
    const stays = 297;
    const room = (legionPx: number) =>
      landingRoom({scrollerClientPx: 723, scrollerPaddingPx: 32, landingPx: stays + legionPx, legionPx});
    expect(room(0)).toBe(394);
    expect(room(150)).toBe(394);
    expect(room(474)).toBe(394);
  });

  it('rounds down, so a fractional box never lets the field overflow', () => {
    expect(landingRoom({scrollerClientPx: 700, scrollerPaddingPx: 20, landingPx: 280.4, legionPx: 0})).toBe(399);
  });

  it('is never negative: a short phone hides the legion', () => {
    expect(landingRoom({scrollerClientPx: 200, scrollerPaddingPx: 20, landingPx: 260, legionPx: 0})).toBe(0);
  });
});

describe('shouldFocusComposerOnOpen', () => {
  const element = (html: string) => {
    const host = document.createElement('div');
    host.innerHTML = html;
    return host.firstElementChild!;
  };

  it.each([
    ['the page', document.body],
    ['nothing', null],
    // The rail's New chat link, or a button that opened the landing.
    ['a link', element('<a href="/">New chat</a>')],
    ['a button', element('<button type="button">New</button>')],
  ])('takes the focus from %s on a fine pointer', (_what, active) => {
    expect(shouldFocusComposerOnOpen(true, active)).toBe(true);
  });

  it.each([
    ['a text input (the rail\'s session filter)', element('<input type="search">')],
    ['a textarea (the composer itself)', element('<textarea></textarea>')],
    ['a select', element('<select></select>')],
    ['an editable region', element('<div contenteditable="true"></div>')],
  ])('never takes it from %s', (_what, active) => {
    expect(shouldFocusComposerOnOpen(true, active)).toBe(false);
  });

  it('never on a coarse pointer: the keyboard would fold the legion away', () => {
    expect(shouldFocusComposerOnOpen(false, document.body)).toBe(false);
    expect(shouldFocusComposerOnOpen(false, null)).toBe(false);
  });
});
