import {inject, Injectable, PLATFORM_ID, signal} from '@angular/core';
import {isPlatformBrowser} from '@angular/common';

const SHOW_TURN_ACTIVITY_KEY = 'cockpit:chat:showTurnActivity';
const STOP_RING_MOTION_KEY = 'cockpit:chat:stopRingMotion';
const REASONING_EXPANDED_KEY = 'cockpit:chat:reasoningExpanded';
const TOOL_CALLS_EXPANDED_KEY = 'cockpit:chat:toolCallsExpanded';
const READING_WIDTH_KEY = 'cockpit:chat:readingWidth';
const TEXT_SIZE_KEY = 'cockpit:chat:textSize';
const PLAYBACK_SPEED_KEY = 'cockpit:chat:playbackSpeed';
const OFFICER_LENS_FOLDED_KEY = 'cockpit:chat:officerLensFolded';
const CLOUD_FOLDERS_FOLDED_KEY = 'cockpit:chat:cloudFoldersFolded';
const CANVAS_CHAT_PERCENT_KEY = 'cockpit:chat:canvasChatPercent';
const CLOSED_CANVASES_KEY = 'cockpit:chat:closedCanvases';
/** Sessions whose closed Canvas is remembered; the oldest entry goes first. */
const CLOSED_CANVASES_KEPT = 100;

/** The chat's share of the chat/Canvas split, in percent, and its bounds. */
export const CANVAS_CHAT_PERCENT_DEFAULT = 40;
export const CANVAS_CHAT_PERCENT_MIN = 25;
export const CANVAS_CHAT_PERCENT_MAX = 75;

const STOP_RING_MOTIONS = ['system', 'always', 'never'] as const;
export type StopRingMotion = typeof STOP_RING_MOTIONS[number];

/** Reading-column width preset for the chat transcript. */
export type ReadingWidth = 'comfortable' | 'wide' | 'full';
export const READING_WIDTHS: readonly ReadingWidth[] = ['comfortable', 'wide', 'full'];

/** Prose text-size preset for the chat transcript. */
export type ChatTextSize = 'small' | 'medium' | 'large';
export const CHAT_TEXT_SIZES: readonly ChatTextSize[] = ['small', 'medium', 'large'];

/** Read-aloud playback speed preset (stored as a string enum via readEnum). */
export type PlaybackSpeed = '0.75' | '1' | '1.25' | '1.5' | '2';
export const PLAYBACK_SPEEDS: readonly PlaybackSpeed[] = ['0.75', '1', '1.25', '1.5', '2'];

/**
 * Device-local display preferences for the persistent-chat view.
 *
 * Stored in localStorage rather than backend-persisted, for the same reason as
 * the appearance theme (see ThemeService): these are per-device *viewing*
 * choices — you might want agent reasoning expanded on a wide desktop but
 * folded on a phone — and they must apply at first paint, before any API
 * response. Nothing here is sent to the agent; it only governs how the client
 * renders what the agent already produced.
 */
@Injectable({providedIn: 'root'})
export class ChatPreferencesService {
  private readonly isBrowser = isPlatformBrowser(inject(PLATFORM_ID));
  readonly showTurnActivity = signal(this.readBool(SHOW_TURN_ACTIVITY_KEY, true));

  setShowTurnActivity(show: boolean): void {
    this.showTurnActivity.set(show);
    this.writeBool(SHOW_TURN_ACTIVITY_KEY, show);
  }

  readonly stopRingMotion = signal<StopRingMotion>(
    this.readEnum(STOP_RING_MOTION_KEY, STOP_RING_MOTIONS, 'system'),
  );

  setStopRingMotion(motion: StopRingMotion): void {
    this.stopRingMotion.set(motion);
    this.writeString(STOP_RING_MOTION_KEY, motion);
  }

  /**
   * Whether agent reasoning ("thinking") blocks render expanded by default.
   * Defaults to `true` — the historical always-open behaviour. This only sets
   * the *initial* state of each reasoning card; the user can still fold/unfold
   * an individual card, and flipping this re-applies the default to all visible
   * cards live (the template binds the `<details open>` attribute to it).
   */
  readonly reasoningExpanded = signal<boolean>(this.readBool(REASONING_EXPANDED_KEY, true));

  /** Set the reasoning-expanded default and persist it for this device. */
  setReasoningExpanded(expanded: boolean): void {
    this.reasoningExpanded.set(expanded);
    this.writeBool(REASONING_EXPANDED_KEY, expanded);
  }

  /** Render individual tool and thought cards inline instead of grouping them. */
  readonly toolCallsExpanded = signal<boolean>(this.readBool(TOOL_CALLS_EXPANDED_KEY, false));

  /** Set the tool-calls-expanded default and persist it for this device. */
  setToolCallsExpanded(expanded: boolean): void {
    this.toolCallsExpanded.set(expanded);
    this.writeBool(TOOL_CALLS_EXPANDED_KEY, expanded);
  }

  /**
   * Officer log lens: fold each `[SITREP]` + sleep-only wake into one line so
   * the transcript reads as his decision history. Only consulted on officer
   * threads (PersistentChatService.isOfficerThread). Defaults to folded.
   */
  readonly officerLensFolded = signal<boolean>(this.readBool(OFFICER_LENS_FOLDED_KEY, true));

  setOfficerLensFolded(folded: boolean): void {
    this.officerLensFolded.set(folded);
    this.writeBool(OFFICER_LENS_FOLDED_KEY, folded);
  }

  /**
   * Cloud folders notice above the transcript, folded to its title line.
   * Defaults to open. A fold holds in every session on this device: a cloud
   * the user has not connected reports itself in each one. A folded notice
   * still takes the warning tone when a folder is not available.
   */
  readonly cloudFoldersFolded = signal<boolean>(this.readBool(CLOUD_FOLDERS_FOLDED_KEY, false));

  setCloudFoldersFolded(folded: boolean): void {
    this.cloudFoldersFolded.set(folded);
    this.writeBool(CLOUD_FOLDERS_FOLDED_KEY, folded);
  }

  /**
   * Reading-column width for the transcript. Defaults to `comfortable` (the
   * ~700px cap, ~94 CPL). `wide` loosens it; `full` removes the cap entirely
   * (the pre-readability-cap full-bleed look). Drives `--chat-content-width`,
   * which both the message column and the composer read.
   */
  readonly readingWidth = signal<ReadingWidth>(
    this.readEnum(READING_WIDTH_KEY, READING_WIDTHS, 'comfortable'),
  );

  /** Set the reading-width preset and persist it for this device. */
  setReadingWidth(width: ReadingWidth): void {
    this.readingWidth.set(width);
    this.writeString(READING_WIDTH_KEY, width);
  }

  /**
   * Prose text size for the transcript. Defaults to `medium` (15px). Only the
   * message body scales; code/tables keep their own fixed sizes. Drives
   * `--chat-body-font-size`.
   */
  readonly textSize = signal<ChatTextSize>(
    this.readEnum(TEXT_SIZE_KEY, CHAT_TEXT_SIZES, 'medium'),
  );

  /** Set the text-size preset and persist it for this device. */
  setTextSize(size: ChatTextSize): void {
    this.textSize.set(size);
    this.writeString(TEXT_SIZE_KEY, size);
  }

  /**
   * Read-aloud playback speed. Defaults to `1` (normal). The custom player's
   * speed control cycles through {@link PLAYBACK_SPEEDS}; the choice persists
   * per device (the single most-requested TTS control industry-wide).
   */
  readonly playbackSpeed = signal<PlaybackSpeed>(
    this.readEnum(PLAYBACK_SPEED_KEY, PLAYBACK_SPEEDS, '1'),
  );

  /** Set the playback speed and persist it for this device. */
  setPlaybackSpeed(speed: PlaybackSpeed): void {
    this.playbackSpeed.set(speed);
    this.writeString(PLAYBACK_SPEED_KEY, speed);
  }

  /**
   * The chat's share of the split while the Canvas (or settings) pane is open.
   * Defaults to 40, so the Canvas gets the larger side: it is where the agent
   * shows its work, like a shared screen, and a page or chart needs the room
   * more than the transcript does. A drag of the gutter holds on this device.
   */
  readonly canvasChatPercent = signal<number>(
    this.readPercent(CANVAS_CHAT_PERCENT_KEY, CANVAS_CHAT_PERCENT_DEFAULT),
  );

  /** Set the chat's share of the split (clamped) and persist it for this device. */
  setCanvasChatPercent(percent: number): void {
    const value = clampChatPercent(percent);
    this.canvasChatPercent.set(value);
    this.writeString(CANVAS_CHAT_PERCENT_KEY, String(value));
  }

  /**
   * The Canvas source the user closed in a session, or null. The page asks
   * when that source arrives again (a return to the session, a reload), so a
   * closed Canvas stays closed until something else is presented.
   */
  closedCanvasSource(threadId: string): string | null {
    const source = this.readClosedCanvases()[threadId];
    return typeof source === 'string' ? source : null;
  }

  /** Remember the closed source of a session's Canvas; null forgets it. */
  setClosedCanvasSource(threadId: string, source: string | null): void {
    const {[threadId]: previous, ...others} = this.readClosedCanvases();
    if (source === null && previous === undefined) return;
    const entries = Object.entries(others);
    if (source !== null) entries.push([threadId, source]);
    this.writeString(
      CLOSED_CANVASES_KEY,
      JSON.stringify(Object.fromEntries(entries.slice(-CLOSED_CANVASES_KEPT))),
    );
  }

  private readClosedCanvases(): Record<string, unknown> {
    if (!this.isBrowser) return {};
    try {
      const stored: unknown = JSON.parse(window.localStorage.getItem(CLOSED_CANVASES_KEY) ?? '{}');
      return stored && typeof stored === 'object' ? {...stored} : {};
    } catch {
      return {}; // blocked or malformed — nothing is remembered
    }
  }

  private readPercent(key: string, fallback: number): number {
    if (!this.isBrowser) return fallback;
    try {
      const raw = window.localStorage.getItem(key);
      const value = raw === null ? NaN : Number(raw);
      return Number.isFinite(value) ? clampChatPercent(value) : fallback;
    } catch {
      return fallback;
    }
  }

  /** Read a stored value, returning the fallback unless it's a known member. */
  private readEnum<T extends string>(key: string, allowed: readonly T[], fallback: T): T {
    if (!this.isBrowser) return fallback;
    try {
      const raw = window.localStorage.getItem(key);
      return (allowed as readonly string[]).includes(raw ?? '') ? (raw as T) : fallback;
    } catch {
      return fallback;
    }
  }

  private writeString(key: string, value: string): void {
    if (!this.isBrowser) return;
    try {
      window.localStorage.setItem(key, value);
    } catch {
      // localStorage blocked (private mode / quota) — applies for this session only.
    }
  }

  private readBool(key: string, fallback: boolean): boolean {
    if (!this.isBrowser) return fallback;
    try {
      const raw = window.localStorage.getItem(key);
      if (raw === 'true') return true;
      if (raw === 'false') return false;
      return fallback; // unset or malformed → default
    } catch {
      // localStorage blocked (private mode / sandbox) — use the default.
      return fallback;
    }
  }

  private writeBool(key: string, value: boolean): void {
    if (!this.isBrowser) return;
    try {
      window.localStorage.setItem(key, String(value));
    } catch {
      // localStorage may be blocked (private mode, quota); the preference still
      // applies for this session, it just won't survive a reload.
    }
  }
}

function clampChatPercent(percent: number): number {
  return Math.round(Math.max(CANVAS_CHAT_PERCENT_MIN, Math.min(CANVAS_CHAT_PERCENT_MAX, percent)));
}
