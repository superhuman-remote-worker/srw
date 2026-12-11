/**
 * The New chat screen's decisions, kept pure so a spec can drive them
 * without mounting the chat (legion_view_on_the_new_chat_landing.md
 * § The screen, § The switch, § An empty legion, a failed read, an old
 * server, § The fold, § Click, keyboard, touch).
 */

export type EmptyStateVariant = 'draft' | 'ready' | 'recovery';

/**
 * What the middle of the landing shows:
 * - `legion`: the read is in, draw it;
 * - `prompts`: the four starter prompts (the switch is off, or the server is
 *   too old to know the read), with today's geometry;
 * - `quiet`: neither, while the switch is undecided (a first visit on this
 *   device), the first read is on its way, or it failed. Nothing is said
 *   about a failure: the screen just keeps its title.
 *
 * `recovery` (a refused start with queued messages) keeps its own content:
 * it is handed no prompts, and never shows the legion.
 *
 * `recovering`: a `draft` landing drawn while that recovery card waits below
 * it (the parent's outbox holds the refused messages). The landing then stays
 * as it was before the legion, the starter prompts in today's geometry, and
 * reads nothing: a legion given the whole scroller's room would push the
 * card's Retry off screen.
 */
export type LandingCentre = 'legion' | 'prompts' | 'quiet';

export function landingCentre(
  variant: EmptyStateVariant,
  showStarterPrompts: boolean,
  hasRead: boolean,
  recovering: boolean,
): LandingCentre {
  if (variant === 'recovery' || recovering || showStarterPrompts) return 'prompts';
  return hasRead ? 'legion' : 'quiet';
}

/** Whether the landing reads the legion at all: not for `recovery`, and not
 *  while a refused start's messages wait in the recovery card. */
export function landingReadsLegion(variant: EmptyStateVariant, recovering: boolean): boolean {
  return variant !== 'recovery' && !recovering;
}

/**
 * Board J's geometry (a 72 px vexillum, 64 px on a phone, and the title on
 * one line on a desktop) only while the legion is on screen. `shown` is the
 * legion's own report: null until it has drawn, false once the fold put it
 * away, and then the landing goes back to today's geometry.
 */
export function landingUsesLegionGeometry(centre: LandingCentre, shown: boolean | null): boolean {
  return centre === 'legion' && shown !== false;
}

/**
 * Whether the variant's subtitle shows. `draft` has none: its sentence is the
 * composer's placeholder (D16). The `ready` subtitle says "pick a starting
 * point below", which is only true over the starter prompts (D17); while a
 * workspace is being created the variant shows that message instead, and
 * keeps it. `recovery` keeps its own.
 */
export function landingShowsSubtitle(variant: EmptyStateVariant, centre: LandingCentre, creating: boolean): boolean {
  if (variant === 'draft') return false;
  if (variant === 'recovery' || creating) return true;
  return centre === 'prompts';
}

/** What the room is measured from, in px. */
export interface LandingMeasure {
  /** The scroller's (`.messages`) client height. */
  scrollerClientPx: number;
  /** The scroller's top and bottom padding together. */
  scrollerPaddingPx: number;
  /** The landing's own box (`.empty-inner`), the legion's host included. */
  landingPx: number;
  /** The legion's host as drawn now; 0 when it is not drawn. */
  legionPx: number;
}

/**
 * The room for the legion's field: the scroller's content height minus what
 * always stays (the landing's paddings, the vexillum, the title and every
 * line around them, with their margins). Measured from the drawn boxes, so a
 * wrapped title, a reading-width setting or an open keyboard all count. The
 * landing never scrolls: the fold gives way until the field fits this.
 */
export function landingRoom(measure: LandingMeasure): number {
  const stays = measure.landingPx - measure.legionPx;
  return Math.max(0, Math.floor(measure.scrollerClientPx - measure.scrollerPaddingPx - stays));
}

/** Where someone is typing: the composer never takes the focus from these. */
const TEXT_ENTRY = 'input, textarea, select, [contenteditable]:not([contenteditable="false"])';

/**
 * The composer takes the focus when the landing opens on a fine pointer: from
 * the page, and from the link or button that opened it (the rail's New chat).
 * Never from a field someone is typing in (the rail's session filter, a
 * settings field), and the composer itself needs nothing. On a phone it does
 * not: a focused input brings up the keyboard, which shrinks the room and
 * would fold the legion away at once.
 */
export function shouldFocusComposerOnOpen(finePointer: boolean, active: Element | null): boolean {
  if (!finePointer) return false;
  return !(active?.matches(TEXT_ENTRY) ?? false);
}
